package kltn.normalize.order;

import java.time.OffsetDateTime;
import java.util.Map;

/**
 * Một dòng file nhập đơn hàng loạt (S3) kèm metadata của file, như dòng Bronze raw
 * (docs/data_samples.md §3.2). {@code raw}: tên cột tiếng Việt → giá trị chuỗi, giữ nguyên.
 * Người gửi là shop {@code merchantId} lấy từ đường dẫn file.
 */
public record BulkRow(String filePath, String merchantId, int rowNo, OffsetDateTime uploadedAt,
                      Map<String, String> raw) {
}
