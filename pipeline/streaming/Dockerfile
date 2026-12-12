# Build context: pipeline/  (docker compose: service streaming)
FROM gradle:8.10.2-jdk17 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/home/gradle/.gradle \
    gradle :streaming:jar --no-daemon --console=plain

# Spark 3.5.1, bản Java 17
FROM spark:3.5.1-scala2.12-java17-ubuntu
USER root

# Kafka connector (+ phụ thuộc: ADD không tự kéo)
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    /opt/spark/jars/
COPY --from=build /src/streaming/build/libs/streaming.jar /opt/spark/jars/
COPY streaming/log4j2.properties /opt/spark/conf/
# /checkpoints có sẵn trong image, thuộc user spark → volume mới gắn vào đó cũng thuộc spark
RUN chmod 644 /opt/spark/jars/*.jar && mkdir /checkpoints && chown spark:spark /checkpoints

USER spark
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--class", "kltn.streaming.StreamingJob", \
            "/opt/spark/jars/streaming.jar"]
