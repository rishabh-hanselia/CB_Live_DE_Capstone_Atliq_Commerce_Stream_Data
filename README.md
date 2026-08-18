# AtliQ Commerce End-to-End Enterprise Data Platform (Speed Lane)

[![Airflow Pipeline Status](https://img.shields.io/badge/Airflow-Scheduled%20DAGs-blue?logo=apacheairflow)](https://airflow.apache.org/)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Confluent%20Cloud-black?logo=apachekafka)
![Azure Databricks](https://img.shields.io/badge/Azure%20Databricks-Structured%20Streaming-orange?logo=databricks)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Unity%20Catalog-blue)

An enterprise-grade, real-time speed lane built for **AtliQ Commerce**. This platform continuously streams live operational data (order events) via Apache Kafka into a Databricks Structured Streaming pipeline using the Medallion Architecture (Bronze, Silver, Gold), orchestrated with Apache Airflow for periodic maintenance and hourly aggregates. 

---

## 🏗️ End-to-End Architecture

![End-to-End Architecture](phase2_architecture.png)

```text
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                     OPERATIONAL LAYER (OLTP)                                           │
│  Live transactional events generated via Python Producer Simulator                                       │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ Continuous Push (Keyed by order_id)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                        EVENT STREAMING LAYER                                           │
│  Confluent Cloud Apache Kafka (Topic: atliq.orders.events)                                             │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Structured Streaming (spark.readStream.format("kafka"))
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   BRONZE LAYER (RAW INGESTION)                                         │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.bronze_order_events)            │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Stream: JSON Parsing, Deduplication by event_id, 10-Min Watermark
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   SILVER LAYER (CLEANSED LAKEHOUSE)                                    │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.silver_order_events)            │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ PySpark Stream: 5-Minute Tumbling Window Aggregations (Revenue & Count)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   GOLD LAYER (REAL-TIME TICKER)                                        │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.gold_revenue_5min)              │
└──────────────────────────────────────────────────┬─────────────────────────────────────────────────────┘
│
│ Apache Airflow Scheduled Ops (Data Quality Gate, OPTIMIZE, Daily Rollup)
▼
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                   SCHEDULED BATCH AGGREGATES                                           │
│  Azure Databricks Unity Catalog ──> Delta Lake Tables (atliq.streaming.gold_daily_summary)             │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 📁 Repository Structure

```text
.
├── airflow/
│   └── dags/
│       └── atliq_streaming_ops_dag.py           # Hourly Airflow DAG for streaming operations
│
├── databricks/
│   └── Capstone_Phase_2_bronze_to_gold.ipynb    # PySpark Notebook for Structured Streaming
│
├── documentation/
│   └── writeup.md                               # Architectural write-up (Batch vs Speed Lane)
│
├── producer/
│   ├── .env.example                             # Template for Confluent Cloud credentials
│   └── order_event_producer.py                  # Python Kafka Producer simulating live events
│
├── screenshots/
│   ├── DAG_failure_screenshot.png               # Screenshot of DQ gate failing (0 events)
│   └── DAG_success_screenshot.png               # Screenshot of successful DAG execution
│
├── phase2_architecture.png                      # Phase 2 End-to-End Architecture Diagram
└── README.md                                    # This project documentation file
```

---

## ⚡ Key Pipeline Capabilities

**1. Kafka Event Streaming & Strict Ordering**
*   **Message Keying**: Events are pushed to Kafka keyed by `order_id`. Kafka’s hashing ensures that all state changes for a single order land in the same partition, guaranteeing chronological processing.
*   **Managed Transport**: Hosted on Confluent Cloud for zero-maintenance infrastructure.

**2. Databricks Structured Streaming (Medallion Architecture)**
*   **Bronze (Raw Append)**: Continuous raw ingestion of Kafka payloads.
*   **Silver (Deduplication & Watermarking)**: JSON parsing with an explicit schema, deduplication via `event_id`, and application of a 10-minute watermark (`event_ts`).
*   **Gold (Tumbling Windows)**: Near real-time revenue and order aggregation over 5-minute tumbling windows, emitting outputs after the watermark crosses the window boundary.

**3. Airflow Orchestration & Quality Gates**
*   **Data Quality Gate (`check_fresh_events`)**: Actively guards downstream reporting by asserting data has landed in the Silver table within the last 2 hours.
*   **Maintenance & Rollups**: Executes Delta `OPTIMIZE` on Silver/Gold tables to combat small file accumulation and computes a deterministic `gold_daily_summary`.

---

## 🛠️ Tech Stack

*   **Event Transport**: Apache Kafka (Confluent Cloud)
*   **Stream Processing**: Azure Databricks (Structured Streaming, Serverless Compute)
*   **Storage**: Delta Lake, Unity Catalog (`atliq.streaming`)
*   **Orchestration**: Apache Airflow (Docker)
*   **Languages**: Python (Producer/DAGs), PySpark

---

## 📄 Documentation Deliverables

*   **Kafka Producer**: Found in [`producer/order_event_producer.py`](producer/order_event_producer.py).
*   **Databricks Streaming Notebook**: Available at [`databricks/Capstone_Phase_2_bronze_to_gold.ipynb`](databricks/Capstone_Phase_2_bronze_to_gold.ipynb).
*   **Airflow Operations DAG**: Located at [`airflow/dags/atliq_streaming_ops_dag.py`](airflow/dags/atliq_streaming_ops_dag.py).
*   **Execution Evidence**: DAG execution screenshots located in [`screenshots/`](screenshots/).
*   **Architecture & Sync Write-Up**: Detailed explanation available at [`documentation/writeup.md`](documentation/writeup.md).
