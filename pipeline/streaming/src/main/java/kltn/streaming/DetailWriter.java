package kltn.streaming;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.format_string;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.to_timestamp;

import java.util.List;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;

/**
 * Bảng chi tiết: mỗi micro-batch tách theo topic, parse JSON, ghi ClickHouse. Không watermark / khử trùng:
 * giữ mọi bản ghi (kể cả sự kiện trễ, gửi lại); bảng ReplacingMergeTree gộp bản ghi trùng khóa khi merge.
 */
final class DetailWriter {

    static final String CANONICAL = "logistics.orders.canonical";
    static final String DLQ = "logistics.orders.dlq";
    static final String TRACKING = "logistics.tracking.events";
    static final String SHIPPER = "logistics.shipper.events";
    static final String FINANCIAL = "logistics.financial.events";
    static final List<String> TOPICS = List.of(CANONICAL, DLQ, TRACKING, SHIPPER, FINANCIAL);

    // Chỉ các trường cần cho bảng (from_json bỏ qua trường thừa). Thời gian đọc dạng chuỗi rồi to_timestamp:
    // nhận ISO 8601 có múi giờ, phần lẻ giây bao nhiêu chữ số cũng được (isoformat() của Python ra 6 chữ số).
    private static final StructType ORDER = StructType.fromDDL(
            "event_type STRING, event_time STRING, processing_time STRING, shipment_id STRING, "
            + "source_channel STRING, merchant_id STRING, partner_id STRING, service_type_id STRING, zone_type STRING, "
            + "sender STRUCT<province_id: STRING>, "
            + "receiver STRUCT<province_id: STRING, ward_id: STRING, address_scheme: STRING>, "
            + "pickup_facility_id STRING, delivery_facility_id STRING, parcel STRUCT<charged_weight_gram: INT>, "
            + "declared_value_vnd BIGINT, cod_amount_vnd BIGINT, fee_payer STRING, "
            + "quote STRUCT<pricing_version: STRING, total_fee_vnd: BIGINT>, "
            + "fee_check STRUCT<status: STRING, delta_vnd: BIGINT>, "
            + "promised_delivery_at STRING, dq_flags ARRAY<STRING>, dq_warnings ARRAY<STRING>");
    private static final StructType REJECT = StructType.fromDDL(
            "dlq_id STRING, failed_at STRING, source_channel STRING, stage STRING, errors ARRAY<STRING>, "
            + "source_ref STRING, duplicate_of STRING");
    // Envelope chung: canonical có source_channel + bưu cục nhận; S4 / S5 / S7 có source_system + facility_id
    private static final StructType EVENT = StructType.fromDDL(
            "event_id STRING, event_type STRING, event_time STRING, processing_time STRING, shipment_id STRING, "
            + "source_system STRING, source_channel STRING, facility_id STRING, pickup_facility_id STRING");
    private static final StructType REMIT = StructType.fromDDL(
            "event_type STRING, event_time STRING, remit_id STRING, shipper_id STRING, facility_id STRING, "
            + "shipments ARRAY<STRUCT<shipment_id: STRING>>, expected_total_vnd BIGINT, remitted_total_vnd BIGINT");

    private DetailWriter() {}

    static void write(Dataset<Row> batch, Long batchId) {
        batch.persist();
        ClickHouse.insert("orders", orders(batch.filter(col("topic").equalTo(CANONICAL))));
        ClickHouse.insert("order_rejects", rejects(batch.filter(col("topic").equalTo(DLQ))));
        ClickHouse.insert("shipment_events", events(batch.filter(col("topic").notEqual(DLQ))));
        Dataset<Row> remits = remittances(batch.filter(col("topic").equalTo(SHIPPER)));
        ClickHouse.insert("cod_remittances", remits);
        ClickHouse.insert("anomaly_alerts", codShortfall(remits));
        batch.unpersist();
    }

    /** order_created → orders, một dòng / đơn. */
    static Dataset<Row> orders(Dataset<Row> canonical) {
        return canonical.select(from_json(col("value"), ORDER).as("o"))
                .filter(col("o.event_type").equalTo("order_created"))
                .select(
                        col("o.shipment_id"),
                        to_timestamp(col("o.event_time")).as("created_at"),
                        to_timestamp(col("o.processing_time")).as("processing_time"),
                        col("o.source_channel"), col("o.merchant_id"), col("o.partner_id"),
                        col("o.service_type_id"), col("o.zone_type"),
                        col("o.sender.province_id").as("sender_province_id"),
                        col("o.receiver.province_id").as("receiver_province_id"),
                        col("o.receiver.ward_id").as("receiver_ward_id"),
                        col("o.receiver.address_scheme").as("receiver_address_scheme"),
                        col("o.pickup_facility_id"), col("o.delivery_facility_id"),
                        col("o.parcel.charged_weight_gram").as("charged_weight_gram"),
                        col("o.declared_value_vnd"), col("o.cod_amount_vnd"), col("o.fee_payer"),
                        col("o.quote.pricing_version").as("pricing_version"),
                        col("o.quote.total_fee_vnd").as("total_fee_vnd"),
                        col("o.fee_check.status").as("fee_check_status"),
                        col("o.fee_check.delta_vnd").as("fee_delta_vnd"),
                        to_timestamp(col("o.promised_delivery_at")).as("promised_delivery_at"),
                        col("o.dq_flags"), col("o.dq_warnings"));
    }

    /** logistics.orders.dlq (normalizer + gateway) → order_rejects. */
    static Dataset<Row> rejects(Dataset<Row> dlq) {
        return dlq.select(from_json(col("value"), REJECT).as("d")).select("d.*")
                .withColumn("failed_at", to_timestamp(col("failed_at")));
    }

    /** Mọi sự kiện có shipment_id (canonical + S4 / S5 / S7) → shipment_events; payload = bản ghi gốc. */
    static Dataset<Row> events(Dataset<Row> records) {
        return records.select(from_json(col("value"), EVENT).as("e"), col("value").as("payload"))
                .filter(col("e.shipment_id").isNotNull())   // cod_remitted / merchant_settlement gộp nhiều vận đơn
                .select(
                        col("e.shipment_id"),
                        to_timestamp(col("e.event_time")).as("event_time"),
                        col("e.event_id"), col("e.event_type"),
                        to_timestamp(col("e.processing_time")).as("processing_time"),
                        coalesce(col("e.source_system"), col("e.source_channel")).as("source"),
                        coalesce(col("e.facility_id"), col("e.pickup_facility_id")).as("facility_id"),
                        col("payload"));
    }

    /** cod_remitted (S5, shipper nộp tiền cuối ca) → cod_remittances, một dòng / phiếu. */
    static Dataset<Row> remittances(Dataset<Row> shipper) {
        return shipper.select(from_json(col("value"), REMIT).as("r"))
                .filter(col("r.event_type").equalTo("cod_remitted"))
                .select(
                        col("r.remit_id"),
                        to_timestamp(col("r.event_time")).as("event_time"),
                        col("r.shipper_id"), col("r.facility_id"),
                        size(col("r.shipments")).as("shipment_count"),
                        col("r.expected_total_vnd"), col("r.remitted_total_vnd"));
    }

    /** Phiếu nộp thiếu → cảnh báo COD_SHORTFALL: so sánh ngay trong bản ghi, không cần state. */
    static Dataset<Row> codShortfall(Dataset<Row> remittances) {
        Column shortfall = col("expected_total_vnd").minus(col("remitted_total_vnd"));
        return remittances.filter(shortfall.gt(0))
                .select(
                        current_timestamp().as("detected_at"),
                        lit("").as("shipment_id"),
                        col("facility_id"),
                        lit("COD_SHORTFALL").as("anomaly_type"),
                        lit("CRITICAL").as("severity"),
                        format_string("Shipper %s nộp thiếu %d / %d VND", col("shipper_id"), shortfall,
                                col("expected_total_vnd")).as("detail"),
                        col("remit_id").as("record_ref"));
    }
}
