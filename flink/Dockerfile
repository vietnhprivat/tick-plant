FROM flink:2.3.1-scala_2.12-java17
USER root
RUN apt-get update -y \
    && apt-get install -y --no-install-recommends python3 python3-pip \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/python3 /usr/bin/python
RUN pip3 install --no-cache-dir --break-system-packages apache-flink==2.3.1
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-5.1.0-2.3.jar \
        https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
    && curl -fsSL -o /opt/flink/lib/zstd-jni-1.5.6-10.jar \
        https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.6-10/zstd-jni-1.5.6-10.jar \
    && mkdir -p /opt/flink/checkpoints \
    && chown flink:flink /opt/flink/checkpoints
USER flink
