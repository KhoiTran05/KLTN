package kltn.normalize.bulk;

import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.net.URI;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import kltn.normalize.bulk.BulkFile.Out;
import kltn.normalize.order.JdbcOrderRegistry;
import kltn.normalize.order.Json;
import kltn.normalize.order.OrderNormalizer;
import kltn.normalize.order.ReferenceData;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Job import file đơn hàng loạt (S3, Spark batch). Tham số: các khóa object dưới {@code landing/bulk_orders/}
 * (DAG {@code bulk_import} truyền các file chưa có báo cáo). Mỗi dòng CSV chạy qua module chuẩn hóa dùng chung
 * như normalizer Kafka Streams ({@link BulkFile#normalize}), ghi đơn chuẩn vào {@code logistics.orders.canonical}
 * (khóa = mã vận đơn), dòng bị từ chối vào {@code logistics.orders.dlq} (khóa = source_ref), rồi ghi báo cáo
 * import của từng file.
 *
 * <p>Dòng được nhận lấy mã vận đơn từ sequence {@code shipment_seq} của OMS (chung với OMS / gateway). Chạy lại
 * một file không sinh đơn mới: sổ {@code pipeline.order_registry} nhận ra {@code source_ref} đã nhận và trả lại
 * mã cũ, {@code event_id} cũng tính từ {@code source_ref}. Ghi Kafka theo at-least-once (Spark batch), bên đọc
 * khử trùng theo {@code event_id}.
 *
 * <p>Cấu hình qua biến môi trường: LAKEHOUSE_URI (mặc định {@code s3a://lakehouse}), S3_ENDPOINT (MinIO;
 * khóa lấy từ AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY), KAFKA_BOOTSTRAP, OMS_JDBC_URL, OMS_USER, OMS_PASSWORD,
 * REF_DIR (bảng S9), TIME_SCALE (phải bằng --time-scale của bộ sinh).
 */
public final class BulkImportJob {

    private static final Logger LOG = LoggerFactory.getLogger(BulkImportJob.class);
    private static final ZoneOffset VN = ZoneOffset.ofHours(7);

    /** Cấu hình gửi xuống executor. */
    record Config(String jdbcUrl, String user, String password, String refDir, double timeScale)
            implements Serializable {
    }

    private BulkImportJob() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            throw new IllegalArgumentException("Cần ít nhất một khóa file dưới " + BulkFile.LANDING);
        }
        String lakehouse = env("LAKEHOUSE_URI", "s3a://lakehouse").replaceFirst("/$", "") + "/";
        Config cfg = new Config(env("OMS_JDBC_URL", "jdbc:postgresql://localhost:5432/oms"), env("OMS_USER", "oms"),
                env("OMS_PASSWORD", "oms"), env("REF_DIR", "_dim_out"), Double.parseDouble(env("TIME_SCALE", "2000")));
        String importRunId = "imp_" + OffsetDateTime.now(VN).format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"));

        SparkSession.Builder builder = SparkSession.builder().appName("bulk_import");
        String endpoint = System.getenv("S3_ENDPOINT");
        if (endpoint != null && !endpoint.isBlank()) {   // MinIO; trên AWS để trống
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
                    .config("spark.hadoop.fs.s3a.path.style.access", "true");
        }
        SparkSession spark = builder.getOrCreate();
        LOG.info("Import {} file, run {}, TIME_SCALE={}", args.length, importRunId, cfg.timeScale());

        // binaryFile: mỗi file một dòng (path, modificationTime, length, content); modificationTime = lúc upload
        String[] paths = Arrays.stream(args).map(k -> lakehouse + k).toArray(String[]::new);
        JavaRDD<Out> out = spark.read().format("binaryFile").load(paths)
                .select("path", "modificationTime", "content").javaRDD()
                .mapPartitions(files -> importPartition(cfg, lakehouse, files))
                .persist(StorageLevel.MEMORY_AND_DISK());   // tính một lần: ghi Kafka rồi gom báo cáo

        StructType schema = new StructType().add("topic", DataTypes.StringType).add("key", DataTypes.StringType)
                .add("value", DataTypes.StringType);
        spark.createDataFrame(out.map(o -> RowFactory.create(o.topic(), o.key(), o.value())), schema)
                .write().format("kafka")
                .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP", "localhost:9092"))
                .save();

        // báo cáo ghi sau khi Kafka đã nhận hết; DAG coi file có báo cáo là đã import
        Map<String, List<ImportReport.Row>> rowsByFile = out.collect().stream()
                .collect(Collectors.groupingBy(Out::filePath, Collectors.mapping(Out::row, Collectors.toList())));
        FileSystem fs = FileSystem.get(URI.create(lakehouse), spark.sparkContext().hadoopConfiguration());
        for (String key : args) {
            ImportReport report = ImportReport.of(key, importRunId, rowsByFile.getOrDefault(key, List.of()));
            try (OutputStream o = fs.create(new Path(lakehouse + BulkFile.reportKey(key)), true)) {
                Json.MAPPER.writerWithDefaultPrettyPrinter().writeValue(o, report);
            }
            LOG.info("{}: {} dòng, nhận {}, từ chối {}, cảnh báo {}", key, report.totalRows(), report.accepted(),
                    report.rejected(), report.warnings());
        }
        spark.stop();
    }

    /** Một partition: một kết nối Postgres cho sổ khử trùng + sequence mã vận đơn. */
    private static Iterator<Out> importPartition(Config cfg, String lakehouse, Iterator<Row> files) throws Exception {
        OrderNormalizer normalizer = Worker.normalizer(cfg);
        List<Out> out = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(cfg.jdbcUrl(), cfg.user(), cfg.password());
             JdbcOrderRegistry registry = new JdbcOrderRegistry(c)) {
            while (files.hasNext()) {
                Row f = files.next();
                String key = f.getString(0).substring(lakehouse.length());
                OffsetDateTime uploadedAt = f.getTimestamp(1).toInstant().atOffset(VN);
                out.addAll(BulkFile.normalize(key, uploadedAt, f.getAs(2), normalizer, registry, () -> nextSeq(c)));
            }
        }
        return out.iterator();
    }

    private static long nextSeq(Connection c) {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT nextval('shipment_seq')")) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            throw new IllegalStateException("Không lấy được shipment_seq", e);
        }
    }

    /** Bảng tham chiếu + merchant / bảng giá / SLA: nạp một lần cho mỗi JVM executor. */
    private static final class Worker {
        private static OrderNormalizer normalizer;

        static synchronized OrderNormalizer normalizer(Config cfg) throws IOException, SQLException {
            if (normalizer == null) {
                try (Connection c = DriverManager.getConnection(cfg.jdbcUrl(), cfg.user(), cfg.password())) {
                    ReferenceData refs = ReferenceData.load(java.nio.file.Path.of(cfg.refDir()), c);
                    normalizer = new OrderNormalizer(refs, cfg.timeScale(), Clock.systemUTC());
                }
            }
            return normalizer;
        }
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
