package kltn.normalize.order;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * {@link OrderRegistry} trên bảng Postgres `pipeline.order_registry` (docker/postgres/init/02_pipeline.sql).
 * Ghi bằng {@code INSERT … ON CONFLICT DO NOTHING}: khóa chính bảo đảm chỉ một tiến trình giữ được khóa.
 * Kết nối ở chế độ autocommit; mỗi lần gọi là một câu lệnh riêng nên thấy được dòng bên kia vừa commit.
 */
public final class JdbcOrderRegistry implements OrderRegistry, AutoCloseable {

    private static final String INSERT = """
            INSERT INTO pipeline.order_registry (merchant_id, merchant_order_ref, shipment_id, source_channel, source_ref)
            VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING""";
    private static final String SELECT = """
            SELECT shipment_id, source_channel, source_ref FROM pipeline.order_registry
            WHERE merchant_id = ? AND merchant_order_ref = ?""";

    private final Connection c;

    /**
     * Nhận và giữ (đóng khi {@link #close()}) một kết nối JDBC. Kết nối không dùng chung giữa các luồng:
     * mỗi task Kafka Streams / partition Spark một đối tượng.
     */
    public JdbcOrderRegistry(Connection connection) throws SQLException {
        this.c = connection;
        c.setAutoCommit(true);
    }

    @Override
    public Registered claim(String merchantId, String merchantOrderRef, Registered candidate) {
        try {
            try (PreparedStatement ins = c.prepareStatement(INSERT)) {
                ins.setString(1, merchantId);
                ins.setString(2, merchantOrderRef);
                ins.setString(3, candidate.shipmentId());
                ins.setString(4, candidate.sourceChannel());
                ins.setString(5, candidate.sourceRef());
                if (ins.executeUpdate() == 1) {
                    return null;
                }
            }
            try (PreparedStatement sel = c.prepareStatement(SELECT)) {
                sel.setString(1, merchantId);
                sel.setString(2, merchantOrderRef);
                try (ResultSet rs = sel.executeQuery()) {
                    rs.next();
                    return new Registered(rs.getString(1), rs.getString(2), rs.getString(3));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Không ghi được pipeline.order_registry", e);
        }
    }

    @Override
    public void close() throws SQLException {
        c.close();
    }
}
