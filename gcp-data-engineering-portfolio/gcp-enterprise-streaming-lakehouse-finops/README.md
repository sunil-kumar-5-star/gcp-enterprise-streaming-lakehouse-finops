# Enterprise GCP Streaming Lakehouse, Data Governance & BigQuery FinOps Platform

Production-grade Google Cloud Data Engineering architecture combining **Terraform IaC**, **Pub/Sub + Dataflow (Apache Beam)** streaming ingestion with Dead-Letter routing, **BigQuery** partitioned/clustered `MERGE` pipelines, **Row-Level Access Policies**, **Cloud Composer (Airflow)** orchestration, and **`INFORMATION_SCHEMA` FinOps cost & slot governance**.

---

## Real-World Problem
At enterprise scale on GCP, teams routinely hit four costly failures:
1. **Unbounded BigQuery Scan Bills:** Analysts and Looker/Power BI dashboards run `SELECT *` against unpartitioned, unclustered event tables—scanning terabytes per query under On-Demand pricing.
2. **Streaming Pipeline Poison Pills:** A single malformed JSON event from an upstream microservice crashes an Apache Beam / Dataflow streaming job into an infinite retry loop, stalling the entire Pub/Sub backlog.
3. **Duplicate Streaming Writes:** Pub/Sub guarantees *at-least-once* delivery. Without deterministic deduplication and idempotent BigQuery `MERGE`, replay spikes inflate revenue and conversion metrics.
4. **Manual ClickOps Infrastructure:** Buckets, datasets, and IAM bindings created manually in the GCP Console drift across `dev`, `staging`, and `prod` with no lifecycle policies or least-privilege service accounts.

---

## Architecture

```mermaid
flowchart LR
    A["Upstream Microservices"] -->|"JSON Events"| B["Cloud Pub/Sub<br/>(events-raw)"]
    B --> C["Cloud Dataflow<br/>(Apache Beam Streaming)"]
    C -->|"Malformed / Schema Breach"| D["GCS Dead-Letter Bucket<br/>+ Pub/Sub DLQ"]
    C -->|"Storage Write API"| E["BigQuery Bronze<br/>(Partitioned by ingestion_ts)"]
    F["Cloud Composer<br/>(Airflow DAG)"] -->|"Idempotent MERGE"| G["BigQuery Silver & Gold<br/>(Clustered + RLS + Mat Views)"]
    G --> H["BI / ML Consumers"]
    I["INFORMATION_SCHEMA.JOBS"] -->|"Slot & TB Scan Audit"| J["BigQuery FinOps View"]
```

---

## Key Architectural Decisions (10-15 YOE Trade-offs)
- **Why Dataflow + DLQ over Direct Pub/Sub-to-BigQuery Subscription:** BigQuery Subscriptions are great for zero-code passthrough, but when you need **schema enforcement, PII hashing, enrichment, and dead-letter routing** before landing in Bronze, Dataflow with `TupleTag` side-outputs prevents poison pills from blocking the stream.
- **Partitioning + Clustering + `require_partition_filter = true`:** BigQuery tables enforce `require_partition_filter = true` in Terraform so an accidental `SELECT *` without a `WHERE event_date >= ...` fails fast in <1s at **$0 cost** instead of scanning 50 TB.
- **Idempotent Silver `MERGE` over `APPEND`:** Because Pub/Sub is at-least-once, Silver deduplicates by `event_id` using `QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC) = 1` inside a scheduled `MERGE`.
- **BigQuery Row-Level Access Policies:** Regional analysts query the same Gold table while `CREATE ROW ACCESS POLICY` restricts rows by `SESSION_USER()` / Google Group—eliminating duplicate regional tables.

---

## Repository Structure
```text
gcp-enterprise-streaming-lakehouse-finops/
├── terraform/
│   └── main.tf                                # Pub/Sub, DLQ, GCS lifecycle, BigQuery datasets & IAM
├── dataflow/
│   ├── __init__.py
│   └── streaming_pipeline.py                  # Beam DoFn validation, PII hashing & DLQ side-output
├── bigquery/
│   ├── 01_silver_gold_merge.sql               # Partitioned/clustered DDL, idempotent MERGE, RLS, Mat View
│   └── 02_bigquery_finops_slot_audit.sql      # INFORMATION_SCHEMA bytes-billed & slot contention audit
├── composer/dags/
│   └── lakehouse_daily_governance_dag.py      # Cloud Composer DAG: Silver MERGE + DQ + FinOps check
├── tests/
│   ├── __init__.py
│   └── test_pipeline_transforms.py            # Local unit tests for validation, PII hashing & DLQ routing
└── README.md
```

## Run Local Unit Tests
```bash
python -m unittest discover -s tests -v
```
