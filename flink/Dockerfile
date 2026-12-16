
FROM flink:1.20.3-scala_2.12-java17

USER root

# Install Python, pip and curl
RUN apt-get update && \
    apt-get install -y python3 python3-pip curl && \
    ln -sf /usr/bin/python3 /usr/bin/python

# Install PyFlink
RUN python -m pip install --no-cache-dir apache-flink==1.20.3

# Install Flink Kafka Connector
RUN curl -fL \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/3.4.0-1.20/flink-connector-kafka-3.4.0-1.20.jar \
    -o /opt/flink/lib/flink-connector-kafka-3.4.0-1.20.jar

# Install Kafka Client dependency
RUN curl -fL \
    https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar \
    -o /opt/flink/lib/kafka-clients-3.4.0.jar

RUN rm -rf /var/lib/apt/lists/*

USER flink
