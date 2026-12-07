package kltn.normalize.order;

/**
 * Sổ đơn đã nhận theo khóa nghiệp vụ {@code (merchant_id, merchant_order_ref)}, dùng chung cho app
 * Kafka Streams và job import S3 để bắt CROSS_CHANNEL_DUPLICATE (bản Postgres: {@link JdbcOrderRegistry}).
 */
@FunctionalInterface
public interface OrderRegistry {

    /** Không khử trùng (test, công cụ chạy thử). */
    OrderRegistry NONE = (merchantId, merchantOrderRef, candidate) -> null;

    /**
     * Ghi {@code candidate} cho khóa nếu khóa chưa có; trả về null nếu ghi được, ngược lại trả về đơn đang giữ
     * khóa. Phải là một thao tác nguyên tử: hai tiến trình cùng ghi một khóa thì chỉ một bên được.
     */
    Registered claim(String merchantId, String merchantOrderRef, Registered candidate);

    /**
     * {@code sourceRef} để nhận ra chính bản ghi đó được xử lý lại (chạy lại job import, đọc lại topic):
     * khi đó không phải trùng, và dòng S3 dùng lại mã vận đơn đã cấp.
     */
    record Registered(String shipmentId, String sourceChannel, String sourceRef) {
    }
}
