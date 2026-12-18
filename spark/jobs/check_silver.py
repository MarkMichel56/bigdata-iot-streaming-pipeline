
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Check-Silver-Schema")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

path = "hdfs://namenode:9000/datalake/silver_haltian"

df = spark.read.parquet(path)

print("\n========== SILVER SCHEMA ==========")
df.printSchema()

print("\n========== SAMPLE RECORDS ==========")
df.select(
    "ingest_date",
    "mqtt_topic",
    "sensor_data_json",
    "message_valid"
).show(5, truncate=False)

print("\n========== RECORD COUNTS ==========")
df.groupBy("ingest_date", "message_valid").count().show()

spark.stop()
