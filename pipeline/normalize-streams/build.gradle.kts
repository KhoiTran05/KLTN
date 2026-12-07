// App Kafka Streams: oms.public.orders (CDC) + partner.orders.raw → logistics.orders.canonical / logistics.orders.dlq
plugins {
    application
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
    implementation(project(":normalize-core"))
    implementation("org.apache.kafka:kafka-streams:3.9.1")   // cùng phiên bản broker trong compose
    implementation("org.postgresql:postgresql:42.7.4")
    implementation("org.slf4j:slf4j-api:2.0.16")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")

    testImplementation("org.apache.kafka:kafka-streams-test-utils:3.9.1")
    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass = "kltn.normalize.streams.NormalizerApp"
}

tasks.test {
    useJUnitPlatform()
    systemProperty("kltn.refDir", rootDir.resolve("../_dim_out").canonicalPath)
    // dùng lại file mẫu (docs/data_samples.md) và bảng giá của test normalize-core
    systemProperty("kltn.coreTestResources", rootDir.resolve("normalize-core/src/test/resources").canonicalPath)
}
