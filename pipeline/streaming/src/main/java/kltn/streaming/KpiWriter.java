package kltn.streaming;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import java.util.List;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;

/**
 * KPI theo cửa sổ event_time. Trên luồng: watermark + khử trùng event_id (bản gửi lại không bị đếm hai lần;
 * sự kiện trễ quá watermark bị loại khỏi KPI, vẫn có trong shipment_events). Trong foreachBatch: gom theo cửa sổ
 * như batch thường, mỗi micro-batch ghi kết quả từng phần, bảng SummingMergeTree cộng dồn.
 */
final class KpiWriter {

    static final List<String> TOPICS = List.of(DetailWriter.CANONICAL, DetailWriter.TRACKING,
            DetailWriter.SHIPPER, DetailWriter.FINANCIAL);

    private static final String WINDOW = StreamingJob.env("KPI_WINDOW_DURATION", "2 minutes");
    private static final String SLIDE = StreamingJob.env("KPI_WINDOW_SLIDING_DURATION", "1 minute");
    private static final String WATERMARK = StreamingJob.env("WM_KPI", "60 seconds");

    // Hợp các trường KPI cần của 4 topic; tên event_type không trùng giữa các topic nên lọc theo event_type là đủ
    private static final StructType EVENT = StructType.fromDDL(
            "event_id STRING, event_type STRING, event_time STRING, facility_id STRING, "
            + "pickup_facility_id STRING, source_channel STRING, partner_id STRING, service_type_id STRING, "
            + "failure_reason_code STRING, cod_collected_vnd BIGINT, "
            + "total_fee_vnd BIGINT, new_total_fee_vnd BIGINT, adjustment_vnd BIGINT, return_fee_vnd BIGINT");

    private static final List<String> INBOUND = List.of(
            "arrived_at_origin_post_office", "arrived_at_hub", "arrived_at_destination_post_office");
    private static final List<String> OUTBOUND = List.of(
            "departed_origin_post_office", "departed_hub", "dispatched_for_delivery");
    private static final List<String> MONEY = List.of(
            "fee_confirmed", "fee_adjusted", "return_fee_charged", "delivered");

    private KpiWriter() {}

    static Dataset<Row> events(Dataset<Row> kafka) {
        return kafka.select(from_json(col("value"), EVENT).as("e")).select("e.*")
                .withColumn("event_time", to_timestamp(col("event_time")))
                .withWatermark("event_time", WATERMARK)
                .dropDuplicatesWithinWatermark("event_id");
    }

    static void write(Dataset<Row> batch, Long batchId) {
        batch.persist();
        Column type = col("event_type");

        Dataset<Row> orders = batch.filter(type.equalTo("order_created"));
        insert("kpi_order_volume_facility", orders
                .groupBy(window(col("event_time"), WINDOW), col("pickup_facility_id"))
                .agg(count(lit(1)).as("order_count")));
        insert("kpi_order_volume_partner_service", orders
                .groupBy(window(col("event_time"), WINDOW), col("source_channel"), col("partner_id"),
                        col("service_type_id"))
                .agg(count(lit(1)).as("order_count")));

        // Quét vào / ra (S4) và giao thất bại (S5) cùng một lần gom theo cơ sở
        Column inbound = type.isInCollection(INBOUND);
        Column outbound = type.isInCollection(OUTBOUND);
        Column failed = type.equalTo("failed_delivery");
        insert("kpi_facility_flow", batch.filter(inbound.or(outbound).or(failed))
                .groupBy(window(col("event_time"), WINDOW), col("facility_id"))
                .agg(
                        count(when(inbound, 1)).as("inbound_count"),
                        count(when(outbound, 1)).as("outbound_count"),
                        count(when(failed, 1)).as("failed_delivery_count"),
                        count(when(type.equalTo("dispatched_for_delivery"), 1)).as("out_for_delivery_count")));
        insert("kpi_failure_reason", batch.filter(failed)
                .groupBy(window(col("event_time"), WINDOW), col("failure_reason_code"))
                .agg(count(lit(1)).as("failed_delivery_count")));
        insert("kpi_returns", batch
                .groupBy(window(col("event_time"), WINDOW))
                .agg(count(when(type.equalTo("returned_to_sender"), 1)).as("returned_count")));

        // Cước chốt + phí hoàn (S7, theo bưu cục nhận) và COD thu (S5 delivered, theo bưu cục phát); cửa sổ trượt
        Column revenue = when(type.equalTo("fee_confirmed"), col("total_fee_vnd"))
                .when(type.equalTo("fee_adjusted"), col("new_total_fee_vnd"))
                .when(type.equalTo("return_fee_charged"), col("return_fee_vnd"));
        insert("kpi_financial", batch.filter(type.isInCollection(MONEY))
                .groupBy(window(col("event_time"), WINDOW, SLIDE), col("facility_id"))
                .agg(
                        sum(revenue).as("total_revenue_vnd"),
                        sum(col("adjustment_vnd")).as("fee_adjustment_vnd"),
                        sum(col("return_fee_vnd")).as("return_fee_vnd"),
                        sum(col("cod_collected_vnd")).as("total_cod_vnd"),
                        count(when(type.equalTo("delivered").and(col("cod_collected_vnd").gt(0)), 1))
                                .as("cod_delivered_count")));
        batch.unpersist();
    }

    /** Tách struct window thành window_start / window_end. Tổng null → mặc định 0. */
    private static void insert(String table, Dataset<Row> agg) {
        ClickHouse.insert(table, agg
                .withColumn("window_start", col("window.start"))
                .withColumn("window_end", col("window.end"))
                .withColumn("ingested_at", current_timestamp())
                .drop("window"));
    }
}
