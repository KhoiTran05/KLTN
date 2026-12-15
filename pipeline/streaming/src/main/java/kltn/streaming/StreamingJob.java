package kltn.streaming;

import java.util.List;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;
import scala.Tuple2;

/**
 * Spark Structured Streaming: 5 topic Kafka v2.0 → ClickHouse.
 * Query {@code detail}: bảng chi tiết orders / order_rejects / shipment_events / cod_remittances ({@link DetailWriter}).
 * Query {@code kpi}: KPI theo cửa sổ kpi_* ({@link KpiWriter}).
 * Query {@code state}: trạng thái theo vận đơn, cảnh báo, sự kiện bị loại ({@link StateWriter}).
 * Mỗi query đọc Kafka riêng, checkpoint riêng.
 * Cấu hình qua biến môi trường.
 */
public final class StreamingJob {

    public static void main(String[] args) throws Exception {
        String checkpoints = env("CHECKPOINT_DIR", "/checkpoints");
        Trigger trigger = Trigger.ProcessingTime(env("SERVING_TRIGGER_INTERVAL", "10 seconds"));

        SparkSession spark = SparkSession.builder().appName("streaming")
                .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate();
        spark.streams().addListener(new ProgressListener());

        readKafka(spark, DetailWriter.TOPICS).writeStream().queryName("detail")
                .option("checkpointLocation", checkpoints + "/detail")
                .trigger(trigger)
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) DetailWriter::write)
                .start();

        KpiWriter.events(readKafka(spark, KpiWriter.TOPICS)).writeStream().queryName("kpi")
                .option("checkpointLocation", checkpoints + "/kpi")
                .trigger(trigger)
                .foreachBatch((VoidFunction2<Dataset<Row>, Long>) KpiWriter::write)
                .start();

        StateWriter.outputs(readKafka(spark, StateWriter.TOPICS)).writeStream().queryName("state")
                .outputMode("update")
                .option("checkpointLocation", checkpoints + "/state")
                .trigger(trigger)
                .foreachBatch((VoidFunction2<Dataset<Tuple2<String, String>>, Long>) StateWriter::write)
                .start();

        spark.streams().awaitAnyTermination();
    }

    private static Dataset<Row> readKafka(SparkSession spark, List<String> topics) {
        return spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", System.getenv("KAFKA_BOOTSTRAP"))
                .option("subscribe", String.join(",", topics))
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", 20000)
                .option("failOnDataLoss", "false")
                // normalizer ghi canonical / dlq bằng transaction (exactly_once_v2): bỏ bản ghi của transaction bị hủy
                .option("kafka.isolation.level", "read_committed")
                .load()
                .selectExpr("topic", "CAST(value AS STRING) AS value");
    }

    static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
