```markdown
# Real-Time Crypto Market Intelligence Platform 🚀

An end-to-end streaming data engineering pipeline that ingests live cryptocurrency trade data from **Binance WebSocket**,
processes it in real time using **Apache Spark Structured Streaming**, 
archives raw data to **HDFS**, exposes SQL analytics via **Apache Hive**, and publishes 1-minute aggregations to **Kafka**.

---

## 📐 Architecture

```text
[Binance WebSocket (Live Data)]
       │
       ▼
[Python Producer (real_producer.py)]
       │  (localhost:29092)
       ▼
[Apache Kafka (KRaft)] ──► crypto-trades ──► [Spark Structured Streaming]
                                                   │
                     ┌─────────────────────────────┼─────────────────────────────┐
                     ▼                             ▼                             ▼
              [Valid Records]              [Invalid Records]           [Deduplication]
                     │                             │                     (Watermark 30s)
                     │                             ▼                             │
                     │                     [Kafka: crypto-dlq]                    │
                     │                                                           ▼
                     │                                              [1-Minute Aggregations]
                     │                                                           │
                     │                     ┌─────────────────────────────────────┼──────────────────┐
                     │                     ▼                                     ▼                  ▼
                     │            [Kafka: crypto-1m]                     [Console (Debug)]   [HDFS: /crypto/raw]
                     │                                                                        (Parquet, partitioned
                     │                                                                         by dt/symbol)
                     │                                                                                │
                     ▼                                                                                ▼
            [DLQ / Raw Archive]                                                            [Apache Hive]
                                                                                           (External Table +
                                                                                            MSCK REPAIR)

```

---

## 🛠️ Tech Stack

| Component | Technology | Purpose |
| --- | --- | --- |
| **Ingestion** | Python + `websocket-client` + `kafka-python` | Real-time data from Binance WebSocket |
| **Message Broker** | Apache Kafka (KRaft mode) | Decoupling, buffering, topic management |
| **Stream Processing** | Apache Spark Structured Streaming | Parsing, deduplication, watermarking, aggregations |
| **Raw Storage** | Apache Hadoop HDFS | Distributed storage for raw Parquet |
| **SQL Layer** | Apache Hive (Metastore + HiveServer2) | SQL analytics over HDFS |
| **Orchestration** | Apache Airflow *(Phase 6 — planned)* | DAGs, retries, monitoring |
| **OLAP Store** | Apache Druid *(Phase 5 — planned)* | Real-time analytics |
| **BI Dashboard** | Apache Superset *(Phase 12 — planned)* | Visualization |
| **Containerization** | Docker + Docker Compose | Reproducible local environment |

---

## 📂 Project Structure

```text
crypto-streaming-platform/
├── docker/
│   ├── docker-compose.yml       # All services (Kafka, Spark, HDFS, Hive)
│   ├── hadoop.env               # Hadoop/HDFS environment variables
│   └── hive-site.xml            # Hive configuration
├── producer/
│   ├── producer.py              # (Legacy) Simulated producer
│   ├── real_producer.py         # Live Binance WebSocket producer
│   └── consumer.py              # (Legacy) Debug consumer
├── spark/
│   ├── spark_streaming.py       # Main Spark Structured Streaming job
│   └── spark-sql-kafka-*.jar    # (Optional) Kafka connector JAR
├── docs/                        # Documentation & specs
├── dags/                        # (Phase 6) Airflow DAGs
├── druid/                       # (Phase 5) Druid specs
├── sql/                         # SQL analytics queries
└── README.md

```

---

## 🚀 Getting Started

### Prerequisites

* Docker Desktop (with WSL 2 backend on Windows)
* Python 3.10+ (inside WSL/Ubuntu)
* 16 GB RAM recommended (8 GB minimum, but tight)

### 1. Start the Infrastructure

```bash
cd docker
docker compose up -d
docker compose ps

```

Wait until all services are `healthy` or `Up`:

| Service | Port(s) | UI |
| --- | --- | --- |
| Kafka | `9092` (internal), `29092` (host) | — |
| Spark Master | `7077`, `8080` | http://localhost:8080 |
| HDFS NameNode | `9000`, `9870` | http://localhost:9870 |
| HiveServer2 | `10000`, `10002` | http://localhost:10002 |

### 2. Initialize the Python Environment

```bash
cd /mnt/d/Toka/crypto-streaming-platform
python3 -m venv venv
source venv/bin/activate
pip install kafka-python websocket-client

```

### 3. Start the Live Producer

In one terminal:

```bash
source venv/bin/activate
cd producer
python3 real_producer.py

```

Example output:

```text
Live: {'trade_id': 7068834856, 'symbol': 'BTCUSDT', 'price': 47116.49, ...}

```

### 4. Start Spark Streaming

In a second terminal:

```bash
docker exec -it spark-master rm -rf /tmp/checkpoints
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  /opt/spark/work-dir/spark_streaming.py

```

Spark will:

1. Read from `crypto-trades`.
2. Split valid vs invalid records.
3. Send invalid records to `crypto-dlq`.
4. Deduplicate on `(symbol, trade_id, event_time)` with a 30s watermark.
5. Compute 1-minute aggregations.
6. Write aggregations to `crypto-1m` (Kafka) + Console.
7. Archive raw valid records to HDFS (`/crypto/raw`, Parquet, partitioned).

---

## 🔍 Verification

### Check Kafka Topics

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

```

### Consume from `crypto-1m` (Aggregations)

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic crypto-1m \
  --from-beginning --max-messages 5 --timeout-ms 10000

```

### Check HDFS Raw Data

```bash
docker exec -it namenode hdfs dfs -ls /crypto/raw
docker exec -it namenode hdfs dfs -ls /crypto/raw/dt=2026-12-23

```

### Query with Hive

```bash
docker exec -it hive-server /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000/;auth=noSasl"

```

Then in Beeline:

```sql
USE crypto;
SHOW TABLES;
SELECT symbol, AVG(price) AS avg_price, COUNT(*) AS trades
FROM raw_trades
WHERE dt = '2026-12-23'
GROUP BY symbol;

```

Expected output:

```text
| symbol  | avg_price  | trades |
|---------|------------|--------|
| BTCUSDT | 47125.75   | 18330  |
| ETHUSDT | 1517.52    | 6970   |
| SOLUSDT | 58.94      | 1582   |

```

---

## 🧠 Design Decisions

### Kafka (KRaft Mode)

* No ZooKeeper dependency (simpler architecture).
* Dual listeners: `kafka:9092` (internal) and `localhost:29092` (host) — resolves the networking mismatch between containerized Spark and host Python.

### Spark Structured Streaming

* **Explicit schema** for fast, safe JSON parsing.
* **Valid/Invalid split**: filtering on `data.trade_id` (not `data` struct) — because in Spark 3.x, invalid JSON yields a struct with all fields `null`, not a `null` struct.
* **DLQ** (`crypto-dlq`) for invalid records via `foreachBatch` — Kafka sink doesn't support `writeStream` directly.
* **Deduplication** on `(symbol, trade_id, event_time)` with a 30s watermark — prevents duplicates from Kafka's at-least-once delivery and cross-run duplicates.
* **1-minute tumbling windows** with `outputMode("append")` — avoids rewriting the entire table on every batch.
* **HDFS archive** (Parquet, partitioned by `dt`/`symbol`) — raw data preserved for historical analytics.

### Hive External Table

* Schema-on-read over `/crypto/raw`.
* `MSCK REPAIR TABLE` registers HDFS partitions in the Metastore.
* `NOSASL` authentication + `doAs=false` for local lab stability.

### Networking

* Dedicated bridge network (`crypto-net`) — all services communicate by container name.
* `hadoop.env` standardizes HDFS/Hadoop configuration across services.

---

## ⚠️ Known Limitations (Lab Setup)

| Area | Limitation | Production Fix |
| --- | --- | --- |
| **Kafka** | `replication.factor = 1` | ≥3 brokers, replication ≥3 |
| **Spark** | 1 worker (1 GB RAM) | Multiple workers, larger memory |
| **HDFS** | 1 datanode, replication 3 | ≥3 datanodes, `dfs.replication=3` |
| **Hive** | `NOSASL` authentication | Kerberos/LDAP |
| **Checkpoints** | `/tmp/checkpoints` (ephemeral) | HDFS checkpoint location |
| **Schema Evolution** | Fixed schema | Schema Registry (Confluent) |
| **Data Quality** | DLQ only | `--chaos` flag, DQ metrics table |
| **Monitoring** | Manual `docker logs` | Airflow health checks, Prometheus |

---

## 🗺️ Roadmap

| Phase | Status | Description |
| --- | --- | --- |
| Phase 0 — Setup | ✅ | WSL, Docker, venv, networking |
| Phase 1 — Producer | ✅ | Live Binance WebSocket producer |
| Phase 2 — Kafka | ✅ | Topics, listeners, verification |
| Phase 3 — Spark Streaming | ✅ | Parsing, DLQ, dedup, aggregations, HDFS archive |
| Phase 4 — Hive | ✅ | External table, partitions, SQL analytics |
| **Phase 5 — Druid** | ⏳ | Real-time OLAP on `crypto-1m` |
| **Phase 6 — Airflow** | ⏳ | DAGs, health checks, compaction |
| **Phase 7 — NoSQL** | ⏳ | MongoDB latest price + Elasticsearch |
| **Phase 8 — Data Quality** | ⏳ | `--chaos` flag, DQ metrics, alerts |
| **Phase 9 — Performance** | ⏳ | Rollup, segment granularity benchmarks |
| **Phase 10 — Analytics** | ⏳ | 8+ SQL queries (Druid + Hive) |
| **Phase 11 — Superset** | ⏳ | Real-time dashboard |
| **Phase 12 — Docs & Demo** | ⏳ | Technical report, presentation |

---

## 📚 References

* [Binance WebSocket Streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
* [Apache Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
* [Apache Kafka KRaft](https://kafka.apache.org/documentation/#kraft)
* [Apache Hive LanguageManual](https://cwiki.apache.org/confluence/display/Hive/LanguageManual)

---

## 👥 Author

**Toka Halawa** — Data Engineering Track

*Real-Time Crypto Market Intelligence Platform*

**Last Updated:** December 2026

```

```
