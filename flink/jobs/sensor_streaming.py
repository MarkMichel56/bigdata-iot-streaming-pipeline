
import json
import math
import time
import urllib.parse
import urllib.request
import urllib.error

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import WatermarkStrategy


# =====================================================
# InfluxDB Configuration
# =====================================================

INFLUX_URL = "http://influxdb:8086/api/v2/write"
INFLUX_ORG = "haltian"
INFLUX_BUCKET = "sensors"
INFLUX_TOKEN = "haltian-project-token"

INFLUX_MEASUREMENT = "sensor_events_v2"

INFLUX_MAX_ATTEMPTS = 3
INFLUX_RETRY_BACKOFF_SECONDS = 1


# =====================================================
# Sensor Classification
# =====================================================

def classify_sensor(data):

    if any(key in data for key in [
        "temp", "humd", "airp", "carbonDioxide"
    ]):
        return "environment"

    if any(key in data for key in [
        "dist", "echo"
    ]):
        return "distance"

    if any(key in data for key in [
        "accx", "accy", "accz",
        "activityLevel", "moveCount"
    ]):
        return "motion"

    if any(key in data for key in [
        "hall", "hallCount", "state"
    ]):
        return "magnetic"

    return "other"


# =====================================================
# InfluxDB Escaping Helpers
# =====================================================

def escape_tag(value):

    return (
        str(value)
        .replace("\\", "\\\\")
        .replace(" ", "\\ ")
        .replace(",", "\\,")
        .replace("=", "\\=")
    )


def escape_field_key(value):

    return (
        str(value)
        .replace("\\", "\\\\")
        .replace(" ", "\\ ")
        .replace(",", "\\,")
        .replace("=", "\\=")
    )


def escape_string_field(value):

    return (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


# =====================================================
# Build InfluxDB Line Protocol
# =====================================================

def build_line_protocol(event, data):

    sensor_id = data.get("tsmTuid") or "unknown"
    sensor_type = classify_sensor(data)
    deployment_group = data.get("deploymentGroupId") or "unknown"
    gateway_id = data.get("tsmGw") or "unknown"

    tags = (
        f"sensor_id={escape_tag(sensor_id)},"
        f"sensor_type={escape_tag(sensor_type)},"
        f"deployment_group={escape_tag(deployment_group)},"
        f"gateway_id={escape_tag(gateway_id)}"
    )

    fields = []

    ignored_fields = {
        "deploymentGroupId",
        "tsmTuid",
        "tsmId",
        "tsmEv",
        "tsmTs",
        "tsmGw",
    }

    invalid_values = {-999, -9999}

    for key, value in data.items():

        if key in ignored_fields or value is None:
            continue

        field_key = escape_field_key(key)

        # Boolean values must be handled before integers
        if isinstance(value, bool):

            fields.append(
                f"{field_key}={str(value).lower()}"
            )

        # Convert all numeric values to FLOAT
        elif isinstance(value, (int, float)):

            if value in invalid_values:
                continue

            try:
                numeric_value = float(value)
            except (ValueError, OverflowError):
                continue

            if not math.isfinite(numeric_value):
                continue

            fields.append(
                f"{field_key}={numeric_value}"
            )

        # Preserve string sensor fields
        elif isinstance(value, str):

            if not value.strip():
                continue

            escaped_value = escape_string_field(value)

            fields.append(
                f'{field_key}="{escaped_value}"'
            )

    # Preserve original JSON for debugging
    raw_json = escape_string_field(
        json.dumps(event, ensure_ascii=False)
    )

    fields.append(
        f'raw_json="{raw_json}"'
    )

    if not fields:
        return None

    # Extract sensor timestamp
    timestamp = data.get("tsmTs")

    try:
        timestamp = int(timestamp)

    except (TypeError, ValueError):
        timestamp = int(time.time() * 1_000_000_000)

    # Convert timestamp to nanoseconds
    if timestamp < 10**11:
        timestamp *= 1_000_000_000

    elif timestamp < 10**14:
        timestamp *= 1_000_000

    return (
        f"{INFLUX_MEASUREMENT},{tags} "
        + ",".join(fields)
        + f" {timestamp}"
    )


# =====================================================
# Write Data to InfluxDB with Retry
# =====================================================

def write_line_to_influx(line):

    url = (
        f"{INFLUX_URL}?"
        + urllib.parse.urlencode({
            "org": INFLUX_ORG,
            "bucket": INFLUX_BUCKET,
            "precision": "ns"
        })
    )

    for attempt in range(1, INFLUX_MAX_ATTEMPTS + 1):

        request = urllib.request.Request(
            url,
            data=line.encode("utf-8"),
            headers={
                "Authorization": f"Token {INFLUX_TOKEN}",
                "Content-Type": "text/plain"
            },
            method="POST"
        )

        try:

            with urllib.request.urlopen(
                request,
                timeout=10
            ) as response:

                if response.status != 204:
                    raise RuntimeError(
                        f"InfluxDB returned {response.status}"
                    )

            return

        except urllib.error.HTTPError as error:

            retryable = (
                error.code in (408, 429)
                or 500 <= error.code < 600
            )

            if not retryable or attempt == INFLUX_MAX_ATTEMPTS:
                raise

        except (urllib.error.URLError, TimeoutError):

            if attempt == INFLUX_MAX_ATTEMPTS:
                raise

        time.sleep(
            INFLUX_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
        )


# =====================================================
# Process Kafka Messages
# =====================================================

def sensor_id_from(data):

    return data.get("tsmTuid", "unknown")


def process_sensor_message(message):

    event = {}
    data = {}

    try:

        event = json.loads(message)

        if not isinstance(event, dict):
            raise ValueError(
                "Kafka message is not a JSON object"
            )

        data = event.get("data", {})

        if not isinstance(data, dict):
            raise ValueError(
                "Message data is not a JSON object"
            )

        line = build_line_protocol(event, data)

        if line is None:

            return json.dumps({
                "status": "skipped",
                "reason": "No valid fields",
                "topic": event.get("topic")
            })

        write_line_to_influx(line)

        return json.dumps({
            "status": "written",
            "sensor_id": sensor_id_from(data),
            "sensor_type": classify_sensor(data),
            "measurement": INFLUX_MEASUREMENT,
            "topic": event.get("topic")
        })

    except urllib.error.HTTPError as error:

        error_body = error.read().decode(
            "utf-8",
            errors="replace"
        )

        print(json.dumps({
            "status": "influx_error",
            "http_status": error.code,
            "error": error_body,
            "topic": event.get("topic"),
            "sensor_id": sensor_id_from(data)
        }, ensure_ascii=False))

        return json.dumps({
            "status": "rejected",
            "http_status": error.code
        })

    except Exception as error:

        print(json.dumps({
            "status": "processing_error",
            "error": str(error),
            "topic": event.get("topic"),
            "sensor_id": sensor_id_from(data)
        }, ensure_ascii=False))

        return json.dumps({
            "status": "error",
            "error": str(error)
        })


# =====================================================
# Flink Streaming Environment
# =====================================================

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(2)

# Checkpoint every 60 seconds
env.enable_checkpointing(60_000)


# =====================================================
# Kafka Source
# =====================================================

kafka_source = (
    KafkaSource.builder()
    .set_bootstrap_servers("kafka:29092")
    .set_topics("haltian-sensors")
    .set_group_id("flink-sensor-consumer")
    .set_starting_offsets(
        KafkaOffsetsInitializer.earliest()
    )
    .set_value_only_deserializer(
        SimpleStringSchema()
    )
    .build()
)


# =====================================================
# Streaming Pipeline
# =====================================================

sensor_stream = env.from_source(
    kafka_source,
    WatermarkStrategy.no_watermarks(),
    "Haltian Kafka Source"
)

processed_stream = sensor_stream.map(
    process_sensor_message
)

processed_stream.print()


# =====================================================
# Execute Flink Job
# =====================================================

env.execute(
    "Haltian Sensor Streaming to InfluxDB"
)
