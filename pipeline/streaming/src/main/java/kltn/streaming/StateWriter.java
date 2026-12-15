package kltn.streaming;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.to_timestamp;

import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.api.java.function.FlatMapGroupsWithStateFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.GroupState;
import org.apache.spark.sql.streaming.GroupStateTimeout;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.types.StructType;
import scala.Tuple2;

import kltn.streaming.ShipmentMachine.Ev;
import kltn.streaming.ShipmentMachine.Order;
import kltn.streaming.ShipmentMachine.Result;
import kltn.streaming.ShipmentMachine.State;

/**
 * Trạng thái theo vận đơn: canonical + tracking + shipper → nhóm theo
 * shipment_id → {@link ShipmentMachine} trong {@code flatMapGroupsWithState} → shipment_state, anomaly_alerts,
 * rejected_events. Hết giờ theo giờ xử lý (ProcessingTimeTimeout), không theo event time: Spark chỉ loại sự
 * kiện trễ hơn watermark trước khi vào state khi dùng EventTimeTimeout, nên ở đây state machine thấy mọi sự kiện và
 * tự ghi LATE_EVENT; hẹn giờ STUCK / LOST vẫn chạy khi bộ sinh đã dừng (watermark không tăng nữa).
 */
final class StateWriter {

    static final List<String> TOPICS = List.of(DetailWriter.CANONICAL, DetailWriter.TRACKING, DetailWriter.SHIPPER);
    static final List<String> TABLES = List.of("shipment_state", "anomaly_alerts", "rejected_events");

    private static final long WATERMARK_S = Long.parseLong(StreamingJob.env("WM_STATE_S", "60"));
    private static final StructType EVENT = StructType.fromDDL(
            "event_id STRING, event_type STRING, event_time STRING, shipment_id STRING, sequence_no INT, "
            + "facility_id STRING, next_facility_id STRING, attempt_no INT, cod_collected_vnd BIGINT, "
            // order_created
            + "pickup_facility_id STRING, service_type_id STRING, source_channel STRING, cod_amount_vnd BIGINT, "
            + "promised_delivery_at STRING, "
            + "sla_leg_deadlines STRUCT<pickup_by: STRING, depart_origin_hub_by: STRING, arrive_dest_hub_by: STRING>");
    private static final ObjectMapper JSON = new ObjectMapper();

    private StateWriter() {}

    static Dataset<Tuple2<String, String>> outputs(Dataset<Row> kafka) {
        double scale = Double.parseDouble(StreamingJob.env("TIME_SCALE", "2000"));
        ShipmentMachine machine = ShipmentMachine.load(Path.of(StreamingJob.env("REF_DIR", "/refs")),
                new ShipmentMachine.Config(
                        WATERMARK_S * 1000,
                        Double.parseDouble(StreamingJob.env("STUCK_FACTOR", "1.5")),
                        Double.parseDouble(StreamingJob.env("LOST_FACTOR", "4")),
                        Long.parseLong(StreamingJob.env("ORPHAN_WAIT_S", "30")) * 1000,
                        Long.parseLong(StreamingJob.env("TOMBSTONE_TTL_S", "600")) * 1000,
                        (long) (24 * 3_600_000 / scale)));

        Dataset<Row> events = kafka.select(from_json(col("value"), EVENT).as("e")).select("e.*")
                .filter(col("shipment_id").isNotNull().and(col("event_type").isInCollection(machine.eventTypes())))
                .select(col("shipment_id"), col("event_id"), col("event_type"),
                        to_timestamp(col("event_time")).as("event_time"), col("sequence_no"),
                        coalesce(col("facility_id"), col("pickup_facility_id")).as("facility_id"),
                        col("next_facility_id"), col("attempt_no"), col("cod_collected_vnd"),
                        col("service_type_id"), col("source_channel"), col("cod_amount_vnd"),
                        to_timestamp(col("promised_delivery_at")).as("promised_at"),
                        to_timestamp(col("sla_leg_deadlines.pickup_by")).as("pickup_by"),
                        to_timestamp(col("sla_leg_deadlines.depart_origin_hub_by")).as("depart_origin_hub_by"),
                        to_timestamp(col("sla_leg_deadlines.arrive_dest_hub_by")).as("arrive_dest_hub_by"))
                .withWatermark("event_time", WATERMARK_S + " seconds");

        return events.groupByKey((MapFunction<Row, String>) r -> r.getString(0), Encoders.STRING())
                .flatMapGroupsWithState(
                        (FlatMapGroupsWithStateFunction<String, Row, State, Tuple2<String, String>>)
                                (sid, rows, state) -> fold(machine, sid, rows, state),
                        OutputMode.Update(), Encoders.javaSerialization(State.class),
                        Encoders.tuple(Encoders.STRING(), Encoders.STRING()), GroupStateTimeout.ProcessingTimeTimeout());
    }

    private static Iterator<Tuple2<String, String>> fold(ShipmentMachine machine, String sid, Iterator<Row> rows,
                                                         GroupState<State> state) throws JsonProcessingException {
        long now = state.getCurrentProcessingTimeMs();
        List<Ev> incoming = new ArrayList<>();
        rows.forEachRemaining(r -> incoming.add(ev(r)));
        State st = state.exists() ? state.get() : new State();
        Result res = machine.step(sid, st, incoming, now, state.getCurrentWatermarkMs());
        if (res.expired()) {
            state.remove();
        } else {
            state.update(st);
            state.setTimeoutDuration(Math.max(1, res.nextCheckAt() - now));
        }
        List<Tuple2<String, String>> out = new ArrayList<>();
        for (ShipmentMachine.Out o : res.out()) {
            out.add(new Tuple2<>(o.table(), JSON.writeValueAsString(o.row())));
        }
        return out.iterator();
    }

    private static Ev ev(Row r) {
        String type = r.getAs("event_type");
        Order order = !type.equals("order_created") ? null : new Order(r.getAs("service_type_id"),
                r.getAs("source_channel"), r.<Long>getAs("cod_amount_vnd"), ms(r, "promised_at"), ms(r, "pickup_by"),
                ms(r, "depart_origin_hub_by"), ms(r, "arrive_dest_hub_by"));
        Integer seq = r.getAs("sequence_no");
        Integer attempt = r.getAs("attempt_no");
        return new Ev(r.getAs("event_id"), type, ms(r, "event_time"), seq == null ? 0 : seq, r.getAs("facility_id"),
                r.getAs("next_facility_id"), attempt == null ? 0 : attempt, r.getAs("cod_collected_vnd"), order);
    }

    private static long ms(Row r, String field) {
        return r. <Timestamp>getAs(field).getTime();
    }

    static void write(Dataset<Tuple2<String, String>> batch, Long batchId) {
        batch.persist();
        for (String table : TABLES) {
            ClickHouse.insert(table, batch.filter(col("_1").equalTo(table)).select("_2").as(Encoders.STRING())
                    .collectAsList());
        }
        batch.unpersist();
    }
}
