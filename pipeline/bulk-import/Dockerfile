# Build context: pipeline/; context phụ `refs` = _dim_out/ (docker compose: service bulk-import).
# Airflow (DAG bulk_import) chạy image này qua DockerOperator; tham số = các khóa file dưới landing/bulk_orders/.
FROM gradle:8.10.2-jdk17 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/home/gradle/.gradle \
    gradle :bulk-import:sparkJars --no-daemon --console=plain -x test

# Spark 3.5.1, bản Java 17
FROM spark:3.5.1-scala2.12-java17-ubuntu
USER root

# Kafka sink (+ phụ thuộc: ADD không tự kéo) và S3A
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    /opt/spark/jars/

# commons-csv 1.12 cần commons-io / commons-codec mới hơn bản của image (2.13 / 1.16): thay bằng bản mới
# (tương thích ngược) để classpath chỉ có một phiên bản
RUN rm /opt/spark/jars/commons-io-2.13.0.jar /opt/spark/jars/commons-codec-1.16.0.jar
COPY --from=build /src/bulk-import/build/spark-jars/ /opt/spark/jars/
COPY bulk-import/log4j2.properties /opt/spark/conf/
COPY --from=refs . /refs
RUN chmod 644 /opt/spark/jars/*.jar

USER spark
ENV REF_DIR=/refs
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--class", "kltn.normalize.bulk.BulkImportJob", \
            "/opt/spark/jars/bulk-import.jar"]
