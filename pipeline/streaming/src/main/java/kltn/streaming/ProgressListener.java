package kltn.streaming;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.streaming.StateOperatorProgress;
import org.apache.spark.sql.streaming.StreamingQueryListener;
import org.apache.spark.sql.streaming.StreamingQueryProgress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Ghi tiến độ từng micro-batch vào streaming_query_progress. */
final class ProgressListener extends StreamingQueryListener {

    private static final Logger LOG = LoggerFactory.getLogger(ProgressListener.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final Map<UUID, String> names = new ConcurrentHashMap<>();   // id query → tên

    @Override
    public void onQueryStarted(QueryStartedEvent event) {
        names.put(event.id(), event.name());
        LOG.info("stream started name={} id={}", event.name(), event.id());
    }

    @Override
    public void onQueryProgress(QueryProgressEvent event) {
        insert(row(event.progress()));
    }

    /** Query rảnh (không có dữ liệu mới, mỗi 10 giây): ghi nhịp tim batch_id = -1 để phân biệt rảnh với ngừng chạy. */
    @Override
    public void onQueryIdle(QueryIdleEvent event) {
        insert(JSON.createObjectNode()
                .put("event_ts", System.currentTimeMillis() / 1000)
                .put("query_name", names.get(event.id()))
                .put("batch_id", -1)
                .toString());
    }

    private static void insert(String row) {
        try {
            ClickHouse.insert("streaming_query_progress", List.of(row));
        } catch (RuntimeException e) {
            LOG.warn("progress insert failed: {}", e.getMessage());
        }
    }

    @Override
    public void onQueryTerminated(QueryTerminatedEvent event) {
        LOG.info("stream terminated id={}", event.id());
    }

    /** Số dòng state / bộ nhớ / dòng bị loại vì quá watermark cộng trên mọi state operator của query. */
    private static String row(StreamingQueryProgress p) {
        long stateRows = 0;
        long stateBytes = 0;
        long droppedLate = 0;
        for (StateOperatorProgress op : p.stateOperators()) {
            stateRows += op.numRowsTotal();
            stateBytes += op.memoryUsedBytes();
            droppedLate += op.numRowsDroppedByWatermark();
        }
        Map<String, Long> duration = p.durationMs();
        return JSON.createObjectNode()
                .put("event_ts", System.currentTimeMillis() / 1000)   // giờ của listener
                .put("query_name", p.name() == null ? "unnamed" : p.name())
                .put("batch_id", p.batchId())
                .put("num_input_rows", p.numInputRows())
                .put("input_rows_per_second", finite(p.inputRowsPerSecond()))
                .put("processed_rows_per_second", finite(p.processedRowsPerSecond()))
                .put("batch_duration_ms", duration.getOrDefault("triggerExecution", 0L))
                .put("add_batch_ms", duration.getOrDefault("addBatch", 0L))
                .put("state_num_rows_total", stateRows)
                .put("state_memory_bytes", stateBytes)
                .put("num_dropped_late_rows", droppedLate)
                .toString();
    }

    /** Tốc độ là NaN / vô cực với batch rỗng. */
    private static double finite(double v) {
        return Double.isFinite(v) ? v : 0.0;
    }
}
