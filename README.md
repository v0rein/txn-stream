# txn-stream
Real-time synthetic bank transactions: Producer -> Redpanda (Kafka) -> Spark Structured Streaming -> Iceberg (bronze) -> dbt-duckdb (silver/gold, anomaly mart) -> Airflow schedule.

## Run
    docker compose up -d redpanda
    docker exec txn-stream-redpanda-1 rpk topic create txn -p 3
    conda create -n txn-stream python=3.11 && conda install -n txn-stream -c conda-forge pip python-confluent-kafka
    python producer/producer.py 20           # events/sec
    docker compose --profile spark up -d spark
    cd dbt && dbt build --profiles-dir .     # PYTHONIOENCODING=utf-8 on Windows
    docker compose --profile airflow up -d airflow   # UI :8080, DAG dbt_txn every 5 min

## Design
- Dedup on `txn_id` (watermark in Spark, `distinct on` in dbt) -> replay-safe.
- Anomaly = per-account z-score > 3 (`fct_anomalies`).
- Skipped: DLQ topic, schema registry, REST Iceberg catalog.
