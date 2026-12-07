// Thư viện chuẩn hóa đơn hàng dùng chung cho app Kafka Streams và job import S3 (Spark batch).
plugins {
    `java-library`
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
    implementation("org.apache.commons:commons-csv:1.12.0")
    // đọc bản ghi nguồn (JSON) và ghi đơn chuẩn / DLQ ra JSON. Cùng phiên bản Jackson có sẵn trong Spark 3.5.1
    // (job import S3 chạy trên classpath của Spark, jackson-module-scala từ chối databind khác 2.15.x)
    api("com.fasterxml.jackson.core:jackson-databind:2.15.2")
    api("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.15.2")

    testImplementation(platform("org.junit:junit-bom:5.11.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    // bảng tham chiếu S9 do dim_seeder sinh (ref_address_alias, ref_admin_unit_mapping, …)
    systemProperty("kltn.refDir", rootDir.resolve("../_dim_out").canonicalPath)
    testLogging.showStandardStreams = true   // in bảng độ chính xác chuẩn hóa địa chỉ
}
