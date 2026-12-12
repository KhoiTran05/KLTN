// Spark Structured Streaming: 5 topic Kafka v2.0 → ClickHouse. Chạy bằng spark-submit trong image Spark (Dockerfile).
plugins {
    java
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(17)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    // có sẵn trong image Spark; Jackson, SLF4J đi kèm Spark.
    // Kafka connector ADD trong Dockerfile, code chỉ gọi format("kafka").
    compileOnly("org.apache.spark:spark-sql_2.12:3.5.1")
}
