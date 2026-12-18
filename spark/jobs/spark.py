
# Daily Batch: Kafka -> Spark -> HDFS
# Silver + Quarantine + Gold

import os
import sys
import json
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


# =====================================================
# 1. Configuration
# =====================================================

KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "haltian-sensors"
)

LAKE = os.getenv(
    "LAKE_PATH", "hdfs://namenode:9000/datalake"
)

SILVER_PATH = f"{LAKE}/silver_haltian_v3"
QUARANTINE_PATH = f"{LAKE}/quarantine_haltian"
GOLD_PATH = f"{LAKE}/gold/haltian_daily"

UI_HOLD_SECONDS = int(
    os.getenv("SPARK_UI_HOLD_SECONDS", "600")
)


# =====================================================
# 2. Validate JSON and Data Types
# =====================================================

validation_schema = StructType([
    StructField("mqtt_topic", StringType(), True),
    StructField("sensor_data", StringType(), True),
    StructField("reject_reason", StringType(), True)
])


def validate_message(raw_json):

    if raw_json is None or not raw_json.strip():
        return None, None, "empty_message"

    try:
        message = json.loads(raw_json)

    except (json.JSONDecodeError, TypeError):
        return None, None, "invalid_json"

    # The message itself must be a JSON object.

    if not isinstance(message, dict):
        return None, None, "invalid_message_type"

    # Validate MQTT topic.

    topic = message.get("topic")

    if topic is None:
        return None, None, "missing_topic"

    if not isinstance(topic, str):
        return None, None, "invalid_topic_type"

    topic = topic.strip()

    if not topic:
        return None, None, "empty_topic"

    # Validate sensor data.

    data = message.get("data")

    if data is None:
        return None, None, "missing_sensor_data"

    if not isinstance(data, dict):
        return None, None, "invalid_sensor_data_type"

    if not data:
        return None, None, "empty_sensor_data"

    return (
        topic,
        json.dumps(data, ensure_ascii=False),
        None
    )


validate_udf = F.udf(
    validate_message,
    validation_schema
)


# =====================================================
# 3. Read Kafka
# =====================================================

def read_kafka(spark, run_date):

    start = datetime.strptime(
        run_date, "%Y-%m-%d"
    ).replace(tzinfo=timezone.utc)

    start_ms = int(start.timestamp() * 1000)

    end_ms = start_ms + 86_400_000

    return (
        spark.read
        .format("kafka")

        .option(
            "kafka.bootstrap.servers",
            KAFKA_SERVERS
        )

        .option(
            "subscribe",
            KAFKA_TOPIC
        )

        .option(
            "startingTimestamp",
            str(start_ms)
        )

        .option(
            "endingTimestamp",
            str(end_ms)
        )

        .option(
            "startingOffsetsByTimestampStrategy",
            "latest"
        )

        .load()

        .where(
            (F.col("timestamp") >=
             F.lit(start_ms / 1000).cast("timestamp"))
            &
            (F.col("timestamp") <
             F.lit(end_ms / 1000).cast("timestamp"))
        )
    )


# =====================================================
# 4. Parse Messages
# =====================================================

def parse_messages(kafka_df):

    raw_df = kafka_df.select(

        F.col("value")
        .cast("string")
        .alias("raw_json"),

        F.col("topic").alias("kafka_topic"),

        F.col("partition"),

        F.col("offset"),

        F.col("timestamp")
        .alias("kafka_timestamp")
    )

    # Validate each message.

    result = (
        raw_df

        .withColumn(
            "validation",
            validate_udf(F.col("raw_json"))
        )

        .select(
            "*",
            F.col("validation.mqtt_topic").alias("mqtt_topic"),
            F.col("validation.sensor_data").alias("sensor_data"),
            F.col("validation.reject_reason").alias("reject_reason")
        )

        .drop("validation")

        .withColumn(
            "payload_hash",
            F.sha2("raw_json", 256)
        )

        .withColumn(
            "ingest_date",
            F.to_date("kafka_timestamp")
        )

        .withColumn(
            "processed_at",
            F.current_timestamp()
        )
    )

    return result


# =====================================================
# 5. Remove Duplicates
# =====================================================

def remove_duplicates(valid_df):

    window = Window.partitionBy(
        "payload_hash"
    ).orderBy(
        "kafka_timestamp",
        "partition",
        "offset"
    )

    ranked = valid_df.withColumn(
        "row_num",
        F.row_number().over(window)
    )

    # Keep the first copy.

    silver = (
        ranked
        .where(F.col("row_num") == 1)
        .drop("row_num", "reject_reason")
    )

    # Move repeated copies to quarantine.

    duplicates = (
        ranked
        .where(F.col("row_num") > 1)
        .drop("row_num")
        .withColumn(
            "reject_reason",
            F.lit("duplicate_message")
        )
    )

    return silver, duplicates


# =====================================================
# 6. Write Daily Data to HDFS
# =====================================================

def write_daily(df, path):

    (
        df.coalesce(1)

        .write

        .mode("overwrite")

        .option(
            "compression",
            "snappy"
        )

        .option(
            "partitionOverwriteMode",
            "dynamic"
        )

        .partitionBy("ingest_date")

        .parquet(path)
    )


# =====================================================
# 7. Main Processing
# =====================================================

def process(spark, run_date):

    sc = spark.sparkContext

    parsed = None
    silver = None
    quarantine = None

    try:

        # ---------------------------------------------
        # Read and parse
        # ---------------------------------------------

        sc.setJobDescription(
            "1. Kafka Read and JSON Validation"
        )

        parsed = parse_messages(
            read_kafka(spark, run_date)
        ).persist()

        total = parsed.count()

        if total == 0:

            print(
                f"No Kafka messages for {run_date}. "
                "Nothing was changed."
            )

            return

        # ---------------------------------------------
        # Separate valid and invalid messages
        # ---------------------------------------------

        sc.setJobDescription(
            "2. Data Quality Check"
        )

        invalid = parsed.where(
            F.col("reject_reason").isNotNull()
        )

        valid = parsed.where(
            F.col("reject_reason").isNull()
        )

        invalid_count = invalid.count()

        valid_count = total - invalid_count

        # ---------------------------------------------
        # Duplicate detection
        # ---------------------------------------------

        sc.setJobDescription(
            "3. Duplicate Detection"
        )

        silver, duplicates = remove_duplicates(valid)

        silver = silver.persist()

        silver_count = silver.count()

        duplicate_count = valid_count - silver_count

        # ---------------------------------------------
        # Build quarantine
        # ---------------------------------------------

        quarantine = (
            invalid.unionByName(duplicates)
            .persist()
        )

        quarantine_count = invalid_count + duplicate_count

        # ---------------------------------------------
        # Write Silver
        # ---------------------------------------------

        if silver_count > 0:

            sc.setJobDescription(
                "4. Write Silver"
            )

            write_daily(
                silver,
                SILVER_PATH
            )

        # ---------------------------------------------
        # Write Quarantine
        # ---------------------------------------------

        if quarantine_count > 0:

            sc.setJobDescription(
                "5. Write Quarantine"
            )

            write_daily(
                quarantine,
                QUARANTINE_PATH
            )

        # ---------------------------------------------
        # Gold Aggregation
        # ---------------------------------------------

        if silver_count > 0:

            sc.setJobDescription(
                "6. Gold Daily Aggregation"
            )

            gold = silver.groupBy(
                "ingest_date",
                "mqtt_topic"
            ).agg(

                F.count("*").alias("messages"),

                F.min(
                    "kafka_timestamp"
                ).alias("first_seen"),

                F.max(
                    "kafka_timestamp"
                ).alias("last_seen")
            )

            sc.setJobDescription(
                "7. Write Gold"
            )

            write_daily(
                gold,
                GOLD_PATH
            )

        # ---------------------------------------------
        # Final Statistics
        # ---------------------------------------------

        print("")
        print("----------------------------------")
        print(f"Date             : {run_date}")
        print(f"Total messages   : {total}")
        print(f"Invalid messages : {invalid_count}")
        print(f"Duplicate messages: {duplicate_count}")
        print(f"Silver records   : {silver_count}")
        print(f"Quarantine records: {quarantine_count}")
        print("----------------------------------")


    finally:

        if quarantine is not None:
            quarantine.unpersist()

        if silver is not None:
            silver.unpersist()

        if parsed is not None:
            parsed.unpersist()


# =====================================================
# 8. Main
# =====================================================

def main(run_date):

    try:
        datetime.strptime(run_date, "%Y-%m-%d")

    except ValueError:
        sys.exit("Invalid date. Use YYYY-MM-DD.")

    spark = (
        SparkSession.builder

        .appName(f"Haltian-Daily-Batch-{run_date}")

        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )

        .config(
            "spark.sql.shuffle.partitions",
            "4"
        )

        .config(
            "spark.sql.sources.partitionOverwriteMode",
            "dynamic"
        )

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        process(spark, run_date)

        if UI_HOLD_SECONDS > 0:

            print("")
            print("----------------------------------")
            print(
                f"Spark UI available for "
                f"{UI_HOLD_SECONDS} seconds."
            )
            print("http://localhost:1404")
            print("----------------------------------")

            time.sleep(UI_HOLD_SECONDS)

    finally:

        spark.stop()

        print("Spark session stopped.")


# =====================================================
# 9. Entry Point
# =====================================================

if __name__ == "__main__":

    yesterday = (
        datetime.now(timezone.utc)
        - timedelta(days=1)
    ).strftime("%Y-%m-%d")

    run_date = (
        sys.argv[1]
        if len(sys.argv) > 1
        else yesterday
    )

    main(run_date)
