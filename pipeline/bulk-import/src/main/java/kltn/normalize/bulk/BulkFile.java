package kltn.normalize.bulk;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import kltn.normalize.order.BulkRow;
import kltn.normalize.order.Json;
import kltn.normalize.order.Normalized;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.OrderNormalizer;
import kltn.normalize.order.OrderRegistry;
import kltn.normalize.pricing.Pricing;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

/**
 * Một file shop upload: {@code landing/bulk_orders/<merchant_id>/<ngày>/<tên>.csv} (docs/data_samples.md §3.1).
 * Đường dẫn file (khóa object, không kèm bucket) là phần đầu của {@code source_ref} = {@code <đường dẫn>#row=N},
 * cùng dạng {@code record_ref} của nhãn S3.
 */
final class BulkFile {

    static final String LANDING = "landing/bulk_orders/";
    static final String REPORTS = "reports/bulk_orders/";
    static final String TOPIC_CANONICAL = "logistics.orders.canonical";
    static final String TOPIC_DLQ = "logistics.orders.dlq";

    private static final Pattern MERCHANT = Pattern.compile("^" + LANDING + "([^/]+)/");
    private static final CSVFormat CSV = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build();

    private BulkFile() {
    }

    /** Shop gửi file: thư mục ngay dưới {@value #LANDING}. */
    static String merchantId(String key) {
        Matcher m = MERCHANT.matcher(key);
        if (!m.find()) {
            throw new IllegalArgumentException("Không phải file dưới " + LANDING + ": " + key);
        }
        return m.group(1);
    }

    /** Báo cáo import nằm cùng đường dẫn dưới {@value #REPORTS}, đuôi .json. */
    static String reportKey(String key) {
        return REPORTS + key.substring(LANDING.length()).replaceFirst("\\.csv$", "") + ".json";
    }

    /** Các dòng dữ liệu (UTF-8, header tiếng Việt), {@code row_no} đếm từ 1 sau dòng header. */
    static List<BulkRow> parse(String key, OffsetDateTime uploadedAt, byte[] content) throws IOException {
        String merchantId = merchantId(key);
        List<BulkRow> rows = new ArrayList<>();
        try (Reader in = new InputStreamReader(new ByteArrayInputStream(content), StandardCharsets.UTF_8);
             CSVParser parser = CSV.parse(in)) {
            int rowNo = 0;
            for (CSVRecord r : parser) {
                rows.add(new BulkRow(key, merchantId, ++rowNo, uploadedAt, r.toMap()));
            }
        }
        return rows;
    }

    /** Một dòng đầu ra: bản ghi Kafka + dòng báo cáo. */
    record Out(String filePath, String topic, String key, String value, ImportReport.Row row) implements Serializable {
    }

    /** Chuẩn hóa mọi dòng của một file. {@code nextSeq}: số thứ tự mã vận đơn cho dòng được nhận. */
    static List<Out> normalize(String key, OffsetDateTime uploadedAt, byte[] content, OrderNormalizer normalizer,
                               OrderRegistry registry, LongSupplier nextSeq) throws IOException {
        List<Out> out = new ArrayList<>();
        for (BulkRow row : parse(key, uploadedAt, content)) {
            Normalized n = normalizer.fromBulkRow(row, registry,
                    () -> Pricing.shipmentId(uploadedAt, nextSeq.getAsLong()));
            out.add(new Out(key, n instanceof Dlq ? TOPIC_DLQ : TOPIC_CANONICAL, n.key(),
                    Json.MAPPER.writeValueAsString(n), ImportReport.Row.of(row.rowNo(), n)));
        }
        return out;
    }
}
