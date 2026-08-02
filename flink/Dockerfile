FROM flink:1.20.1-scala_2.12-java17
ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20
RUN curl -fsSL -o /opt/flink/lib/flink-connector-kafka.jar \
  "https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"
RUN curl -fsSL -o /opt/flink/lib/flink-metrics-prometheus.jar \
  "https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/1.20.1/flink-metrics-prometheus-1.20.1.jar"
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip \
  && rm -rf /var/lib/apt/lists/* \
  && pip3 install --no-cache-dir apache-flink==1.20.1
COPY flink/fraud_job.py /opt/flink/usrlib/fraud_job.py
