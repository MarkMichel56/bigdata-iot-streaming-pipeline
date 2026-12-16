from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.watermark_strategy import WatermarkStrategy

# 1. Create Flink execution environment
env = StreamExecutionEnvironment.get_execution_environment()

# 2. Set parallelism
env.set_parallelism(2)

# 3. Configure Kafka source
kafka_source = (
    KafkaSource.builder()
    .set_bootstrap_servers("kafka:29092")
    .set_topics("haltian-sensors")
    .set_group_id("flink-sensor-consumer")
    .set_starting_offsets(KafkaOffsetsInitializer.latest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

# 4. Read stream from Kafka
sensor_stream = env.from_source(
    kafka_source,
    WatermarkStrategy.no_watermarks(),
    "Haltian Kafka Source"
)

# 5. Print incoming messages
sensor_stream.print()

# 6. Execute job
env.execute("Haltian Sensor Streaming Job")