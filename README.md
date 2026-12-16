# Real-time IoT data engineering pipeline

A data engineering project that ingests, streams, processes and stores IoT sensor data with Apache Kafka, Apache Flume, Apache Flink and Docker.

## 1. Project overview

The pipeline reads IoT sensor events from an MQTT stream, passes them through Flume and Kafka, and processes them in real time with Flink.

I use it to practise:

- Real-time ingestion and message streaming.
- Distributed processing.
- Data validation and transformation.
- Data lake design with batch and stream processing.
- Running services with Docker.

Processing, storage, orchestration and monitoring components are added in stages.

## 2. Architecture

### Current pipeline

```mermaid
flowchart LR
    A["Haltian MQTT Stream"] --> B["Python Ingestion Service"]
    B --> C["Apache Flume"]
    C --> D["Apache Kafka"]
    D --> E["Apache Flink"]
    E --> F["Console Output"]

    G["Docker Compose"] -.-> B
    G -.-> C
    G -.-> D
    G -.-> E
```

### Target architecture (planned)

This is the planned final design:

```mermaid
flowchart TB
    A["IoT Sensor Data<br/>MQTT"] --> B["Python Ingestion"]
    B --> C["Apache Flume"]
    C --> D["Apache Kafka"]

    D --> E["Apache Flink<br/>Real-Time Processing"]
    D --> H["Apache Spark<br/>Batch Processing"]

    E --> L["InfluxDB"]
    L --> M["Grafana"]

    H --> F["HDFS<br/>Raw Data - Bronze"]
    F --> G["HDFS<br/>Processed Data - Silver"]
    G --> I["HDFS<br/>Aggregated Data - Gold"]
    I --> J["Analytics & Reporting"]

    K["Apache Airflow<br/>Workflow Orchestration"] -.-> H
```

*The project status section lists what is not built yet.*

## 3. Technology stack

| Technology           | Role                             |
| -------------------- | -------------------------------- |
| Python               | MQTT ingestion and data handling |
| MQTT                 | IoT messaging protocol           |
| Apache Flume         | Data collection and forwarding   |
| Apache Kafka         | Distributed event streaming      |
| Apache Flink         | Real-time stream processing      |
| Apache Hadoop / HDFS | Distributed data storage         |
| Apache Spark         | Batch processing and analytics   |
| Apache Airflow       | Workflow orchestration           |
| InfluxDB             | Time-series data storage         |
| Grafana              | Monitoring and visualization     |
| Docker               | Containerization                 |
| Docker Compose       | Multi-service deployment         |

## 4. Data pipeline workflow

### Step 1: Data source

The data source is the Haltian MQTT stream. The producer subscribes to this topic:

```text
cloudext/json/pr/fi/office/#
```

Messages contain readings such as:

- Temperature (`temp`)
- Humidity (`humd`)
- Air pressure (`airp`)
- Carbon dioxide (`carbonDioxide`)
- Distance (`dist`)
- Hall sensor measurements (`hall`, `hallCount`)

Different messages can contain different fields.

### Step 2: Python ingestion

A Python service uses the Paho MQTT client to:

- Connect to the MQTT broker and subscribe to the sensor topic.
- Put incoming messages on a thread-safe queue.
- Decode JSON payloads.
- Attach the original MQTT topic to each message.
- Send the event to Flume over TCP.

A background worker thread does the forwarding, so it is separate from message reception.

### Step 3: Apache Flume

The Flume agent receives events from the Python service. It uses:

- Source: Netcat Source on port `44444`.
- Channel: Memory Channel.
- Sink: Kafka Sink.

The Memory Channel buffers events until they are sent to Kafka.

### Step 4: Apache Kafka

Events are stored in the `haltian-sensors` topic:

| Property                  | Value             |
| ------------------------- | ----------------- |
| Topic                     | `haltian-sensors` |
| Partitions                | 3                 |
| Replication factor        | 1                 |
| Internal bootstrap server | `kafka:29092`     |

Kafka keeps a durable event log, so each consumer can read the events independently. Kafka UI shows topics, partitions and messages.

### Step 5: Apache Flink

The Flink setup has:

- One JobManager.
- Two TaskManagers with two task slots each.
- A Kafka Source connector.
- A PyFlink streaming job.

The current job:

1. Connects to Kafka.
2. Subscribes to `haltian-sensors`.
3. Starts from the latest offsets.
4. Reads messages as strings.
5. Prints them to check that streaming works.

Next come JSON parsing, sensor classification, validation and transformation.

## 5. Docker infrastructure

Docker Compose runs these services:

| Service             | Container                  | Purpose                         |
| ------------------- | -------------------------- | ------------------------------- |
| MQTT                | `mqtt-broker`              | Local MQTT broker               |
| Python Ingestion    | `haltian-python-ingestion` | Sensor data producer            |
| Flume               | `flume-agent`              | Event collection and forwarding |
| ZooKeeper           | `project-zookeeper`        | Kafka coordination              |
| Kafka               | `project-kafka`            | Event streaming                 |
| Kafka UI            | `kafka-ui`                 | Kafka monitoring interface      |
| Flink JobManager    | `flink-jobmanager`         | Flink job coordination          |
| Flink TaskManager 1 | `flink-taskmanager-1`      | Stream execution                |
| Flink TaskManager 2 | `flink-taskmanager-2`      | Stream execution                |

### Web interfaces

| Interface       | Local URL                                      |
| --------------- | ---------------------------------------------- |
| Kafka UI        | [http://localhost:8081](http://localhost:8081) |
| Flink Dashboard | [http://localhost:8082](http://localhost:8082) |

## 6. Project structure

```text
Final-Project/
│
├── docker-compose.yml
├── .gitignore
├── README.md
│
├── mqtt/
│   └── config/
│       └── mosquitto.conf
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py
│
├── flume/
│   ├── Dockerfile
│   └── conf/
│       ├── flume.conf
│       └── log4j2.xml
│
└── flink/
    ├── Dockerfile
    └── jobs/
        └── sensor_streaming.py
```

## 7. Running the pipeline

### Prerequisites

- Docker Desktop.
- Docker Compose.
- Git.
- Enough memory for the containers.

### Start the services

Clone the repository:

```bash
git clone <YOUR_REPOSITORY_URL>
cd <YOUR_REPOSITORY_FOLDER>
```

Build and start:

```bash
docker compose up -d --build
```

Check the containers:

```bash
docker compose ps
```

### Check the logs

```bash
docker logs -f haltian-python-ingestion
docker logs -f flume-agent
docker logs -f project-kafka
```

Kafka UI is at `http://localhost:8081` and the Flink Dashboard is at `http://localhost:8082`.

### Submit the Flink job

```bash
docker exec flink-jobmanager mkdir -p /opt/flink/jobs
docker cp ./flink/jobs/sensor_streaming.py flink-jobmanager:/opt/flink/jobs/sensor_streaming.py
docker exec flink-jobmanager flink run -py /opt/flink/jobs/sensor_streaming.py
```

## 8. Data lake layers

The final design uses the Medallion Architecture:

| Layer  | Contents                                  |
| ------ | ----------------------------------------- |
| Bronze | Raw sensor events as received             |
| Silver | Validated, cleaned and transformed records |
| Gold   | Aggregated datasets for analytics         |

Keeping the raw data lets you trace records and reprocess them.

## 9. Roadmap

### Phase 1: completed

- [x] Docker Compose infrastructure.
- [x] MQTT data source integration.
- [x] Python MQTT ingestion service.
- [x] Thread-safe message queue.
- [x] JSON message handling in the producer.
- [x] TCP event forwarding to Flume.
- [x] Apache Flume Netcat Source.
- [x] Flume Memory Channel.
- [x] Flume Kafka Sink.
- [x] Apache Kafka topic creation and configuration.
- [x] Kafka UI integration.
- [x] Apache Flink cluster deployment.
- [x] PyFlink environment setup.
- [x] Kafka Connector integration with Flink.
- [x] Initial Kafka-to-Flink streaming job submission.

### Phase 2: in progress

- [ ] JSON parsing inside Flink.
- [ ] Sensor type classification.
- [ ] Data validation and quality checks.
- [ ] Handling missing values and invalid sensor readings.
- [ ] Duplicate event detection.
- [ ] Real-time data transformation.

### Planned

- [ ] Hadoop HDFS integration.
- [ ] Raw data storage in the Bronze layer.
- [ ] Cleaned data storage in the Silver layer.
- [ ] Apache Spark batch processing.
- [ ] Gold layer analytics and aggregations.
- [ ] Apache Airflow workflow orchestration.
- [ ] InfluxDB time-series storage.
- [ ] Grafana dashboards and monitoring.
- [ ] End-to-end pipeline testing and documentation.

## 10. Engineering challenges

The project deals with, or will deal with:

- Sensor messages with differing fields.
- Networking between separate Docker services.
- Kafka internal and external listeners.
- Connecting Flume to Kafka.
- Configuring the Flink Kafka Connector.
- PyFlink's Python and Java dependencies.
- Message flow between ingestion and processing.
- Growing from real-time ingestion into a data lake.

## 11. Future improvements

- Configurable retries and error handling.
- A dead-letter path for malformed events.
- Event-time processing and watermarks.
- Checkpointing and fault tolerance.
- Schema management and consistent event formats.
- Automated deployment and integration tests.
- Resource monitoring and performance tuning.

## 12. Project status

Phase 1 is complete: MQTT ingestion, Python message handling, Flume forwarding, Kafka streaming and initial Flink consumption.

Phase 2 (Flink processing) is in progress. HDFS, Spark, Airflow, InfluxDB and Grafana are planned for later phases.
