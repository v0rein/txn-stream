# txn-stream

Real-time synthetic bank transactions, end to end on one laptop: Kafka-compatible ingest, Spark Structured Streaming into an Iceberg bronze table, dbt marts with data quality tests and a quarantine, scheduled by Airflow. A second lane (ClickHouse + Grafana) serves a live dashboard from the same topic.

```mermaid
flowchart LR
  P[producer.py<br/>synthetic txn, 5% anomalies] -->|topic txn| R[(Redpanda)]
  R --> S[Spark Structured Streaming<br/>watermark + dedup]
  S -->|10 s micro-batch| B[(Iceberg bronze.txn<br/>hadoop catalog)]
  B --> D[dbt-duckdb]
  D --> STG[stg_txn]
  D --> Q[quarantine_txn]
  STG --> M[fct_txn_minutely]
  STG --> A[fct_anomalies]
  AF[Airflow, every 5 min] -.->|dbt build| D
  R -->|own consumer group| CH[(ClickHouse<br/>Kafka engine + MVs)]
  CH --> G[Grafana, 5 s refresh]
```

Everything runs locally in Docker. No cloud account is needed; see [Moving to the cloud](#moving-to-the-cloud) for what would change.

## Run

Needs Docker and conda. From the repo root:

    docker compose up -d redpanda
    docker exec txn-stream-redpanda-1 rpk topic create txn -p 3
    conda create -n txn-stream python=3.11 && conda install -n txn-stream -c conda-forge pip
    pip install -r producer/requirements.txt dbt-duckdb==1.11.1
    python producer/producer.py 20                       # events/sec; Ctrl+C flushes and exits
    docker compose --profile spark up -d spark           # Kafka -> Iceberg, continuous
    cd dbt && dbt build --profiles-dir .                 # set PYTHONIOENCODING=utf-8 on Windows
    docker compose --profile compact run --rm compact    # Iceberg maintenance; stop the spark service first
    docker compose --profile airflow up -d airflow       # UI on :8080, DAG dbt_txn every 5 min
    docker compose --profile realtime up -d              # ClickHouse + Grafana; dashboard at http://localhost:3000 (anonymous viewer)
    python scripts/smoke_realtime.py                     # produce 200 events, wait until ClickHouse has them, print latency

## Test

No broker, Spark or Docker needed. CI (`.github/workflows/ci.yml`) runs the same three commands.

    python tests/test_producer.py      # event schema, allowed values, uuid4, determinism, anomaly rate
    cd dbt && dbt parse --profiles-dir . && cd ..
    python tests/test_dbt_models.py    # dbt build on a Parquet fixture, then asserts on the marts

`test_dbt_models.py` points the bronze source at a generated fixture (`scripts/make_fixture.py`) through the dbt var `bronze_location`, builds into a temporary DuckDB file, and checks dedup, quarantine and anomaly behaviour, plus all 14 schema tests.

[![ci](https://github.com/v0rein/txn-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/v0rein/txn-stream/actions/workflows/ci.yml)

## Design

| Concern | How | Why |
|---|---|---|
| Replay safety | Spark `dropDuplicates(txn_id)` under a 10 min watermark, then `stg_txn` keeps the latest delivery per `txn_id`. | Kafka is at-least-once; Spark state only covers the watermark, so dbt is the final dedup. |
| Rejected rows | `quarantine_txn` holds every bronze row `stg_txn` drops, with a `reason` (`non_positive_amount`, `superseded_duplicate`). | Rejects are countable instead of silently gone. `stg_txn` + `quarantine_txn` = bronze, tested. |
| Anomaly rule | Per-account z-score > 3, only for accounts with at least 30 transactions. | Max possible z is (n-1)/sqrt(n), which cannot reach 3 below n = 11. Without the guard, thin accounts are never flagged and the mart's tests pass vacuously. |
| Live dashboard | ClickHouse Kafka engine (own consumer group) -> `txn.raw` (`ReplacingMergeTree` on `txn_id`) and a per-minute per-channel aggregate, both via materialized views; Grafana polls every 5 s. | Seconds-fresh numbers without waiting for the 10 s Spark trigger or a dbt run. The batch lane stays the source of truth for marts and anomalies. |
| Testability | Producer event building is a pure `make_event(rng)`; the dbt source location is a var. | Tests run in seconds with no infrastructure. |

## Measured

One local run on 2026-11-29 (Windows 11, 16 GB, Docker Desktop), about 7 hours of event time at ~5 events/s average:

| Metric | Value |
|---|---|
| Events in `stg_txn` | 137,371 across 200 accounts |
| Ingest lag (`ingested_at - ts`), median / p95 | 5.0 s / 9.6 s, bounded by the 10 s trigger |
| Iceberg bronze files, before compaction | 87,283 Parquet data files (avg ~1.6 rows each), 694 snapshots, 694 manifests, 2,083 metadata files |
| Iceberg bronze files, after compaction | 2 Parquet data files (72 MB on disk), 1 snapshot, 1 manifest, 701 metadata files (698 `metadata.json`, which Iceberg does not expire here). Row count identical, 137,371. |
| `fct_anomalies` rows | 1,931 (1.4%), all 200 accounts past the 30-row guard (~690 rows each) |
| `quarantine_txn` rows | 0: the producer never emits a non-positive amount and Spark's dedup caught every replay. The fixture test is what proves the quarantine path. |
| `dbt build`, before compaction (host, not the Airflow container) | 9 min 10 s, PASS=18. The two models that scan bronze took 248 s and 281 s; everything downstream took under 1 s. |
| `dbt build`, after compaction | 11 s wall (3.35 s inside dbt), PASS=18. `stg_txn` 0.34 s, `quarantine_txn` 0.31 s. Mart row counts unchanged (`stg_txn` 137,371, `fct_anomalies` 1,931, `quarantine_txn` 0). |
| Compaction run (`spark/compact.py`, Docker, stream stopped) | About 61 min, almost all of it in `rewrite_data_files`, which rewrote 87,283 files (196 MB) into 2. The other three procedures took seconds. |

Realtime lane, `scripts/smoke_realtime.py` (same machine, 2026-12-06): produce N events, poll ClickHouse until all are queryable.

| Metric | Value |
|---|---|
| Produce -> queryable in ClickHouse | 5.5 s typical over 10 passing runs (N = 200, once 2,000): 7 runs at 5.5-5.6 s, the others 1.45, 3.47 and 4.52 s. Includes the script's 0.2 s poll interval. |
| Container memory while ingesting | ClickHouse ~500 MiB, Grafana ~400 MiB, Redpanda ~400 MiB |

**After compaction the build fits its schedule, but only until the files pile up again.** 11 s against a 5 min DAG interval, down from 9 min 10 s. The cause was the small-file count, not data volume. The stream still commits every 10 s, so the table regrows at about 12,000 files per hour, and compaction itself took an hour on 87k files. Compaction is manual today; the cost grows with the backlog, so run it often.

## Skipped, and when to add it

| Skipped | Add it when |
|---|---|
| Dead-letter topic for unparseable events | Producers you do not control. Today Spark drops rows with null `txn_id` or `amount` (`spark/stream.py`). |
| Schema registry | More than one producer or schema evolution. |
| Scheduled compaction | `spark/compact.py` runs by hand and needs the stream stopped (`remove_orphan_files` can race a live writer). Add a DAG task or cron that pauses the stream, compacts, and resumes, or a longer trigger interval, once the stream runs unattended. |
| Rolling anomaly baseline | Spending drifts over time. The z-score is over the whole table, not a window. |
| Incremental dbt models | Compaction alone no longer keeps `dbt build` under 5 minutes. Every run rescans all of bronze, so the 11 s above grows with total history, not with new rows. |
| Streaming anomaly detection | The live dashboard only lists amounts above a fixed 50M IDR threshold. The per-account z-score model stays in dbt (`fct_anomalies`); add a ClickHouse running mean/stddev per account when anomalies must alert in seconds. |
| Retention / TTL in ClickHouse | `txn.raw` and `txn.per_minute` grow forever and have no partitioning. Add `PARTITION BY toDate(ts)` and a `TTL` once it outgrows the laptop. |
| Exact live aggregates | `txn.per_minute` counts every delivery, so a redelivered event is counted twice there (the raw table dedups). Query `txn.raw FINAL` or switch to an aggregating table keyed on `txn_id` when exactness matters. |
| ClickHouse / Grafana auth | Passwordless `default` user, anonymous Grafana. Fine on localhost; add credentials before exposing the ports. |
| Dashboard for the dbt marts | Someone other than the author reads the marts. The Grafana board covers only the live lane. |

## Moving to the cloud

The pipeline logic does not change; the plumbing does.

- **Kafka**: point `bootstrap.servers` at MSK or Confluent Cloud, add SASL/TLS config.
- **Iceberg catalog**: the hadoop catalog on a local path becomes Glue or a REST catalog on S3. Change `spark.sql.catalog.lake.*` in `spark/stream.py` and the `bronze_location` var (marked `ponytail:` in `dbt/models/sources.yml`).
- **Spark**: local mode becomes EMR, Dataproc or Databricks; checkpoint moves to object storage.
- **dbt**: DuckDB reading Iceberg directly works for one reader. Several readers or a BI tool mean Snowflake, Athena or Trino with the matching dbt adapter.
- **ClickHouse**: here it plays the warehouse role a cloud warehouse (Snowflake) would play for the live lane, serving low-latency aggregates straight from the topic; in the cloud that is ClickHouse Cloud or Snowflake with Snowpipe Streaming, and Grafana points at it unchanged.
- **Airflow**: MWAA or Cloud Composer; the DAG is a single `dbt build`.

## License

MIT, see [LICENSE](LICENSE).
