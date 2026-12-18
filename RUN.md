# IoT Data Streaming Pipeline — Run Guide

This guide explains how to configure, start, verify, and stop the project using Docker Compose on Windows.

## 1. Prerequisites

Install and start:

- Docker Desktop
- Git

Make sure Docker Desktop is running before executing Docker commands.

## 2. Get the Project

If you have not cloned the repository yet, open **Command Prompt** and run:

```cmd
git clone https://github.com/MarkMichel56/bigdata-iot-streaming-pipeline.git
cd bigdata-iot-streaming-pipeline
```

If the project is already on your computer, open Command Prompt in the existing project folder instead.

## 3. Configure Environment Variables

Create your local `.env` file from the example:

```cmd
copy .env.example .env
```

Open `.env` and replace the placeholder values:

```env
INFLUXDB_PASSWORD=your_password
INFLUXDB_TOKEN=your_token
GRAFANA_PASSWORD=your_password
```

Use your own values. Keep `.env` private; it is excluded from Git tracking. Do not upload it to GitHub.

**Important:** InfluxDB's initialization variables are applied when its data directory is initialized for the first time. Changing `.env` later does not automatically change credentials in an already-initialized InfluxDB volume.

## 4. Validate the Docker Compose Configuration

From the project root folder, run:

```cmd
docker compose config --quiet
```

If the command finishes without an error, the Compose configuration is valid.

## 5. Build and Start the Pipeline

Build the images and start the services in the background:

```cmd
docker compose up -d --build
```

Check service status:

```cmd
docker compose ps -a
```

Some services may take a little time to become ready. Check their logs if a service exits or does not become healthy:

```cmd
docker compose logs --tail 100
```

To inspect one service:

```cmd
docker compose logs --tail 100 kafka
docker compose logs --tail 100 flume
docker compose logs --tail 100 python-ingestion
docker compose logs --tail 100 flink-jobmanager
```

## 6. Verify the Streaming Pipeline

### 6.1 Check Kafka

List Kafka topics:

```cmd
docker exec project-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

The main project topic is:

```text
haltian-sensors
```

To read a few records from the beginning of the topic:

```cmd
docker exec project-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic haltian-sensors --from-beginning --max-messages 5
```

This command reads existing records; it does not delete or modify them.

### 6.2 Check Flink

Open the Flink dashboard and confirm that the JobManager and TaskManagers are available. The project includes a Flink job submission service that submits the configured streaming job after the Flink cluster is ready.

### 6.3 Check HDFS

Open the Hadoop NameNode web interface. You can also inspect the HDFS report from the NameNode container:

```cmd
docker exec hadoop-namenode hdfs dfsadmin -report
```

If your Compose file uses a different NameNode container name, check the exact name using:

```cmd
docker compose ps
```

### 6.4 Check Spark

The Spark UI is exposed while a Spark application is running. The project maps the Spark UI to host port `14000`. If no Spark application is active, the UI may not show an active application.

Spark batch job files are located in:

```text
spark/jobs/
```

### 6.5 Check InfluxDB and Grafana

Open the InfluxDB and Grafana interfaces listed below. Use the credentials configured in `.env`. The Grafana dashboard will show data only after the relevant data-writing and dashboard configuration steps have completed.

## 7. Web Interfaces

| Component | Local URL |
|---|---|
| Kafka UI | http://localhost:18081 |
| Flink Dashboard | http://localhost:18082 |
| Hadoop NameNode | http://localhost:9870 |
| Hadoop DataNode | http://localhost:9864 |
| InfluxDB | http://localhost:18086 |
| Grafana | http://localhost:3000 |
| Spark UI | http://localhost:14000 |

The Spark UI is temporary and is available while a Spark application is running.

## 8. Stop and Restart the Pipeline

To stop the containers while preserving Docker volumes and stored data:

```cmd
docker compose stop
```

To start the existing containers again:

```cmd
docker compose start
```

To stop and remove the containers and Compose network **without deleting named volumes**, use:

```cmd
docker compose down
```

**Do not use `docker compose down -v`** unless you intentionally want to delete the Compose-managed volumes and their persistent data.

## 9. Troubleshooting

### A service is not running

```cmd
docker compose ps -a
docker compose logs --tail 100 SERVICE_NAME
```

Replace `SERVICE_NAME` with the service name shown by `docker compose ps -a`.

### A port is already in use

Check whether another application is using the required host port, then stop that application or update the port mapping in `docker-compose.yml`.

### The pipeline starts but no new sensor events appear

Check the ingestion and Flume logs first:

```cmd
docker compose logs --tail 100 python-ingestion
docker compose logs --tail 100 flume
```

Then check whether new records are arriving in the `haltian-sensors` Kafka topic using the Kafka consumer command in Section 6.1.

---

## Notes

- Run Docker Compose commands from the project root directory (the folder containing `docker-compose.yml`).
- Keep `.env` local and private.
- Persistent data is stored in Docker volumes and mounted project directories.
- Stopping containers with `docker compose stop` does not remove the containers or their volumes.
