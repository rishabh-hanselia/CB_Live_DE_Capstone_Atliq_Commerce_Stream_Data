# AtliQ Commerce — Phase 2: Real-Time Lane

## Architecture
Phase 2 builds a speed lane beside the Phase 1 batch pipeline. While the batch pipeline (Phase 1) is ideal for nightly rollups and executive dashboards, the speed lane allows the operations team to answer real-time questions, like current order volumes or sudden revenue drops.

![Phase 2 Architecture](./phase2_architecture.png)

## Repository Structure

- [producer/order_event_producer.py](./producer/order_event_producer.py) - Kafka Producer script to stream live order events.
- [producer/.env.example](./producer/.env.example) - Template for Confluent Cloud credentials.
- [databricks/Capstone_Phase_2_bronze_to_gold.ipynb](./databricks/Capstone_Phase_2_bronze_to_gold.ipynb) - Databricks Structured Streaming notebook processing events from Bronze to Gold layers.
- [airflow/dags/atliq_streaming_ops_dag.py](./airflow/dags/atliq_streaming_ops_dag.py) - Airflow DAG for streaming table maintenance and hourly rollups.
- [screenshots/DAG_success_screenshot.png](./screenshots/DAG_success_screenshot.png) - Screenshot of successful Airflow DAG run.
- [screenshots/DAG_failure_screenshot.png](./screenshots/DAG_failure_screenshot.png) - Screenshot of Airflow DQ task failing upon producer stop.

## Write-Up: Batch vs. Speed Lane & Implementation Details

### Speed Lane vs. Batch Lane
- **Batch Lane (Phase 1)**: Syncs the OLTP database to the analytics warehouse every night. It is exactly right for most historical reporting and standard business metrics where next-day availability is sufficient.
- **Speed Lane (Phase 2)**: Events stream through Kafka the moment they happen and are processed continuously by Databricks Structured Streaming. This is essential when a business needs to monitor operational health in real time, such as detecting sudden drops in revenue, managing real-time inventory, or responding instantly to anomalies. The two lanes run side by side, as batch and streaming often coexist in real-world scenarios.

### Why events are keyed by `order_id`
Kafka guarantees ordering within a single partition. By using `order_id` as the message key, we ensure that all events for a specific order (e.g., order placed, payment received) are consistently routed to the same partition. This guarantees that the order's lifecycle events are processed in the exact sequence they occurred, preventing out-of-order anomalies.

### Why Gold windows appear late
The Gold layer calculates revenue in 5-minute tumbling windows based on the event timestamp, and applies a 10-minute watermark to handle late-arriving data. A window is only emitted *after* it completely closes—which happens when the watermark advances past the window's end time. Thus, rows for a given time window will naturally appear 10–15 minutes behind real time. This ensures correctness by allowing late events to be included in the calculation rather than discarded.
