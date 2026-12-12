package kltn.streaming;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * Ghi ClickHouse qua HTTP, định dạng JSONEachRow. Cột vắng / null trong JSON lấy giá trị mặc định của cột;
 * thời gian Spark ghi dạng ISO 8601 có múi giờ nên lưu đúng thời điểm.
 */
final class ClickHouse {

    private static final String URL = "http://" + StreamingJob.env("CLICKHOUSE_HOST", "localhost")
            + ":" + StreamingJob.env("CLICKHOUSE_PORT", "8123") + "/";
    private static final String DB = StreamingJob.env("CLICKHOUSE_DB", "logistics");
    private static final String USER = StreamingJob.env("CLICKHOUSE_USER", "admin");
    private static final String PASSWORD = StreamingJob.env("CLICKHOUSE_PASSWORD", "");
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private ClickHouse() {}

    /** Cả micro-batch gom về driver, một lệnh INSERT / bảng (ít part nhỏ). */
    static void insert(String table, Dataset<Row> rows) {
        insert(table, rows.toJSON().collectAsList());
    }

    /** Lỗi → ném ngoại lệ: micro-batch thất bại, query dừng, khởi động lại chạy tiếp từ checkpoint. */
    static void insert(String table, List<String> jsonRows) {
        if (jsonRows.isEmpty()) {
            return;
        }
        String query = URLEncoder.encode("INSERT INTO " + DB + "." + table + " FORMAT JSONEachRow",
                StandardCharsets.UTF_8).replace("+", "%20");
        HttpRequest request = HttpRequest.newBuilder(
                        URI.create(URL + "?date_time_input_format=best_effort&query=" + query))
                .header("X-ClickHouse-User", USER)
                .header("X-ClickHouse-Key", PASSWORD)
                .POST(HttpRequest.BodyPublishers.ofString(String.join("\n", jsonRows)))
                .build();
        try {
            HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("INSERT " + table + ": HTTP " + response.statusCode() + " " + response.body());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
