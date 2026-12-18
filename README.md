# Real-time big data engineering pipeline

A data engineering project that collects, streams, processes and stores IoT sensor data with Kafka, Flume, Flink, Spark, HDFS and Docker.

## 1. Project overview

The pipeline reads live events from the Haltian MQTT stream and processes them in two paths: streaming with Flink and batch with Spark.

I use it to practise:

- Real-time ingestion and message streaming.
- Stream and batch processing.
- Data validation and duplicate detection.
- Data lake design.
- Running services with Docker.

## 2. Architecture

```mermaid
flowchart TB
    A["Haltian MQTT Stream"] --> B["MQTT Broker"]
    B --> C["Python Ingestion"]
    C --> D["Apache Flume"]
    D --> E["Apache Kafka"]

    E --> F["Apache Flink<br/>Stream Processing"]
    E --> G["Apache Spark<br/>Batch Processing"]

    F --> H["InfluxDB"]
    H --> I["Grafana"]

    G --> J["HDFS<br/>Bronze / Silver / Gold"]
```

## 3. Technology stack

| Technology           | Role                             |
| -------------------- | -------------------------------- |
| Python               | MQTT ingestion and data handling |
| MQTT / Mosquitto     | IoT messaging and broker         |
| Apache Flume         | Data collection and forwarding   |
| Apache Kafka         | Distributed event streaming      |
| Apache Flink         | Stream processing                |
| Apache Spark         | Batch processing                 |
| Apache Hadoop / HDFS | Distributed data storage         |
| InfluxDB             | Time-series data storage         |
| Grafana              | Visualization and monitoring     |
| Docker Compose       | Multi-service deployment         |

## 4. Data pipeline workflow

### Step 1: Data source

The Haltian MQTT stream sends readings such as temperature, humidity, air pressure, carbon dioxide and distance. Different messages can contain different fields, and the processing keeps them.

### Step 2: Python ingestion

A Python service subscribes to the stream and forwards events to Flume.

### Step 3: Apache Flume

Flume receives the events and publishes them to Kafka.

### Step 4: Apache Kafka

Events are stored in the `haltian-sensors` topic, where Flink and Spark read them.

### Step 5: Stream processing with Flink

Flink processes the Kafka events for time-series storage in InfluxDB and visualization in Grafana.

### Step 6: Batch processing with Spark

Spark reads Kafka records for a selected date and:

1. Parses the JSON messages and checks their structure.
2. Detects invalid or malformed records.
3. Finds duplicates by hashing the payload.
4. Separates valid records from rejected ones.
5. Produces aggregations and writes to HDFS.

## 5. Data lake strategy

The data lake follows the Medallion Architecture:

| Layer      | Contents                    | Path                              |
| ---------- | --------------------------- | --------------------------------- |
| Bronze     | Raw ingested data           | `/datalake/bronze`                |
| Silver     | Cleaned and validated data  | `/datalake/silver_haltian_v3`     |
| Gold       | Aggregated data             | `/datalake/gold/haltian_daily`    |
| Quarantine | Invalid or rejected records | `/datalake/quarantine_haltian`    |

## 6. Service interfaces

| Interface       | Local URL              |
| --------------- | ---------------------- |
| Kafka UI        | http://localhost:18081 |
| Flink Dashboard | http://localhost:18082 |
| InfluxDB        | http://localhost:18086 |
| Grafana         | http://localhost:3000  |
| Hadoop NameNode | http://localhost:9870  |
| Hadoop DataNode | http://localhost:9864  |
| Spark UI        | http://localhost:1404  |

The Spark UI is available only while a Spark application is running.

## 7. Project structure

```text
Final project/
│
├── docker-compose.yml
│
├── mqtt/
│   ├── config/
│   ├── data/
│   └── log/
│
├── producer/
│
├── flume/
│   └── conf/
│
├── flink/
│   └── jobs/
│       └── sensor_streaming.py
│
├── spark/
│   └── jobs/
│       └── spark.py
│
└── hadoop/
    └── config/
        ├── core-site.xml
        └── hdfs-site.xml
```

## 8. Running the pipeline

You need Docker Desktop, Docker Compose and Git.

```bash
git clone <YOUR_REPOSITORY_URL>
cd <YOUR_PROJECT_FOLDER>
docker compose up -d
docker compose ps
```

To stop the services:

```bash
docker compose stop
```

Docker volumes keep the data between restarts.

## 9. Roadmap

### Implemented

- [x] Docker Compose infrastructure.
- [x] MQTT ingestion.
- [x] Flume to Kafka integration.
- [x] Kafka streaming environment.
- [x] Spark batch processing.
- [x] HDFS data lake.

### In progress and planned

- [ ] More stream processing and data quality rules.
- [ ] Apache Airflow orchestration.
- [ ] Better monitoring.
- [ ] More HDFS DataNodes.
- [ ] More dashboards.
