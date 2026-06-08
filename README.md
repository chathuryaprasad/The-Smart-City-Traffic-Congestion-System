# Smart City Traffic System (Lambda Architecture) — Student Project

This project simulates a **Smart City Traffic System** for **4 junctions in Colombo**.
It follows a simple **Lambda Architecture**:

- **Speed layer (real-time):** Kafka → Storm (Python bolt) → PostgreSQL (alerts + fact table)
- **Batch layer (nightly):** PostgreSQL → Airflow DAG → CSV report

## 1) Prerequisites

- Docker Desktop (with Docker Compose)
- Python 3.10+ 

## 2) Start the environment

From the project root:

```bash
docker compose up -d
```

Optional : create the Kafka topic with multiple partitions:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\kafka_topic_setup.ps1 -Topic traffic -Partitions 3
```

UIs / endpoints:

- Airflow UI: http://localhost:8080 (admin/admin)
- PostgreSQL: localhost:5432 (user/pass: postgres/postgres, db: traffic)
- Kafka (host access): localhost:9092
- Storm UI (after adding Storm services): http://localhost:8081

## 3) Run the Kafka producer (host)

```bash
python -m pip install -r producer/requirements.txt
python producer/traffic_producer.py
```

For a short moke test (send 5 events then exit):

```bash
set MAX_EVENTS=5
python producer/traffic_producer.py
```

### Alternative: run the producer in Docker

This avoids any host Python version issues:

```bash
docker compose --profile demo run --rm -e MAX_EVENTS=50 -e SEND_INTERVAL_SECONDS=0.2 producer
```

You should see console logs like:

```
Sent: junction_1 (Bambalapitiya) - 15.2 km/h - OK - vehicles=33
Sent: junction_2 (Maradana) - 7.4 km/h - CRITICAL - vehicles=55
```

## 4) Storm streaming layer

Storm services are started via Docker Compose.
The topology uses:

- Python **ShellSpout** (`storm/multilang/traffic_spout.py`) to consume Kafka topic `traffic`
- Python **ShellBolt** (`storm/multilang/congestion_bolt.py`) to compute congestion + write to Postgres

To submit the topology (once Storm is running):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\submit_topology.ps1
```

Or run the Flux command directly:

```bash
docker compose exec storm-nimbus bash -lc "storm jar $STORM_FLUX_JAR org.apache.storm.flux.Flux --remote /opt/storm/topology/traffic-topology.yaml"
```

> Note: the exact Flux jar path can differ by Storm image; see `storm/README-storm.md` if provided.

## 5) Airflow nightly report

The DAG `nightly_traffic_report` runs daily at midnight and writes:

- `airflow/reports/daily_report.csv`

You can also trigger it manually from the Airflow UI.

## Database tables

Created automatically on first Postgres startup:

- `public.traffic`
- `public.traffic_alerts`
- `public.traffic_window_5m` (5-minute tumbling window aggregates per junction)

---