// Job import file đơn hàng loạt S3 (Spark batch): landing/bulk_orders/*.csv
//   → logistics.orders.canonical / logistics.orders.dlq + báo cáo import theo file (reports/bulk_orders/).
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

val spark = "3.5.1"   // cùng bản với image Spark

dependencies {
    implementation(project(":normalize-core"))
    implementation("org.apache.commons:commons-csv:1.12.0")
    implementation("org.postgresql:postgresql:42.7.4")
    compileOnly("org.apache.spark:spark-sql_2.12:$spark")   // có sẵn trong image Spark

    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    systemProperty("kltn.refDir", rootDir.resolve("../_dim_out").canonicalPath)
    // dùng lại file mẫu (docs/data_samples.md §3.1) và bảng giá của test normalize-core
    systemProperty("kltn.coreTestResources", rootDir.resolve("normalize-core/src/test/resources").canonicalPath)
}

// Jar của job + thư viện → /opt/spark/jars. Jackson bỏ ra (image có sẵn, cùng phiên bản); commons-io /
// commons-codec của commons-csv mới hơn bản trong image, Dockerfile xóa bản cũ của image.
tasks.register<Sync>("sparkJars") {
    from(tasks.jar)
    from(configurations.runtimeClasspath) {
        exclude("jackson-*.jar")
    }
    into(layout.buildDirectory.dir("spark-jars"))
}
