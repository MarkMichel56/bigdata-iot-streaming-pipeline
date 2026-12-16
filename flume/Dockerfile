
FROM eclipse-temurin:8-jre-jammy

ENV FLUME_VERSION=1.11.0
ENV FLUME_HOME=/opt/flume

# Install required tools and download Apache Flume
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl tar \
    && curl -fL https://dlcdn.apache.org/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz \
       -o /tmp/flume.tar.gz \
    && tar -xzf /tmp/flume.tar.gz -C /opt \
    && mv /opt/apache-flume-${FLUME_VERSION}-bin ${FLUME_HOME} \
    && rm /tmp/flume.tar.gz \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/flume

# Start Flume Agent
CMD ["/opt/flume/bin/flume-ng", "agent", "--conf", "/opt/flume/conf", "--conf-file", "/opt/flume/conf/flume.conf", "--name", "agent", "-Dflume.root.logger=INFO,console"]
