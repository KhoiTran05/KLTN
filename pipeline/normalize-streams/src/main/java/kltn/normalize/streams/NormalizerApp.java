package kltn.normalize.streams;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Clock;
import java.util.Properties;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import kltn.normalize.order.JdbcOrderRegistry;
import kltn.normalize.order.Json;
import kltn.normalize.order.Normalized;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.OrderNormalizer;
import kltn.normalize.order.OrderRegistry;
import kltn.normalize.order.ReferenceData;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Normalizer: đọc đơn OMS (CDC) và đơn S2 (gateway), chạy module chuẩn hóa dùng chung, ghi đơn chuẩn
 * vào {@value #TOPIC_CANONICAL} (khóa = mã vận đơn) và bản ghi lỗi vào {@value #TOPIC_DLQ} (khóa = source_ref).
 *
 * <p>Topology không có state store: khử trùng đi qua bảng Postgres `pipeline.order_registry`, dùng chung với
 * job import S3. Ghi Kafka theo exactly-once; bảng Postgres nằm ngoài giao dịch Kafka, nên khi task chạy lại
 * một bản ghi thì sổ nhận ra chính bản ghi đó qua {@code source_ref} và không tính là trùng.
 *
 * <p>Cấu hình qua biến môi trường: KAFKA_BOOTSTRAP, OMS_JDBC_URL, OMS_USER, OMS_PASSWORD, REF_DIR (bảng S9),
 * TIME_SCALE (phải bằng --time-scale của bộ sinh), APPLICATION_ID.
 */
public final class NormalizerApp {

    public static final String TOPIC_OMS_ORDERS = "oms.public.orders";
    public static final String TOPIC_PARTNER_RAW = "partner.orders.raw";
    public static final String TOPIC_CANONICAL = "logistics.orders.canonical";
    public static final String TOPIC_DLQ = "logistics.orders.dlq";

    private static final Logger LOG = LoggerFactory.getLogger(NormalizerApp.class);

    static final Serde<JsonNode> JSON_IN = Serdes.serdeFrom(
            (topic, node) -> {
                throw new UnsupportedOperationException("chỉ dùng để đọc");
            },
            (topic, bytes) -> {
                try {
                    return bytes == null ? null : Json.MAPPER.readTree(bytes);
                } catch (IOException e) {
                    throw new SerializationException("Bản ghi không phải JSON trên " + topic, e);
                }
            });
    static final Serde<Normalized> JSON_OUT = Serdes.serdeFrom(
            (topic, value) -> {
                try {
                    return Json.MAPPER.writeValueAsBytes(value);
                } catch (IOException e) {
                    throw new SerializationException(e);
                }
            },
            (topic, bytes) -> {
                throw new UnsupportedOperationException("chỉ dùng để ghi");
            });

    private NormalizerApp() {
    }

    /** {@code registries}: mỗi task gọi một lần để có sổ khử trùng riêng (một kết nối Postgres). */
    static Topology topology(OrderNormalizer normalizer, Supplier<OrderRegistry> registries) {
        StreamsBuilder b = new StreamsBuilder();
        KStream<String, Normalized> oms = b.stream(TOPIC_OMS_ORDERS, Consumed.with(Serdes.String(), JSON_IN))
                .process(() -> new Normalize(registries, normalizer::fromOmsCdc), Named.as("normalize-oms"));
        KStream<String, Normalized> partner = b.stream(TOPIC_PARTNER_RAW, Consumed.with(Serdes.String(), JSON_IN))
                .process(() -> new Normalize(registries, normalizer::fromPartner), Named.as("normalize-partner"));
        oms.merge(partner, Named.as("merge-channels"))
                .split(Named.as("route-"))
                .branch((k, v) -> v instanceof Dlq,
                        Branched.withConsumer(s -> s.to(TOPIC_DLQ, Produced.with(Serdes.String(), JSON_OUT)), "dlq"))
                .defaultBranch(
                        Branched.withConsumer(s -> s.to(TOPIC_CANONICAL, Produced.with(Serdes.String(), JSON_OUT)), "canonical"));
        return b.build();
    }

    /** Chuẩn hóa từng bản ghi; đổi khóa sang mã vận đơn / source_ref; bỏ bản ghi không sinh sự kiện. */
    static final class Normalize implements Processor<String, JsonNode, String, Normalized> {

        private final Supplier<OrderRegistry> registries;
        private final BiFunction<JsonNode, OrderRegistry, Normalized> fn;
        private ProcessorContext<String, Normalized> ctx;
        private OrderRegistry registry;

        Normalize(Supplier<OrderRegistry> registries, BiFunction<JsonNode, OrderRegistry, Normalized> fn) {
            this.registries = registries;
            this.fn = fn;
        }

        @Override
        public void init(ProcessorContext<String, Normalized> context) {
            ctx = context;
            registry = registries.get();
        }

        @Override
        public void process(Record<String, JsonNode> record) {
            if (record.value() == null) {
                return;
            }
            Normalized out = fn.apply(record.value(), registry);
            if (out != null) {
                ctx.forward(record.withKey(out.key()).withValue(out));
            }
        }

        @Override
        public void close() {
            if (registry instanceof AutoCloseable c) {
                try {
                    c.close();
                } catch (Exception e) {
                    LOG.warn("Đóng kết nối sổ khử trùng lỗi", e);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String jdbcUrl = env("OMS_JDBC_URL", "jdbc:postgresql://localhost:5432/oms");
        String user = env("OMS_USER", "oms"), password = env("OMS_PASSWORD", "oms");
        double timeScale = Double.parseDouble(env("TIME_SCALE", "2000"));

        ReferenceData refs;
        try (Connection c = DriverManager.getConnection(jdbcUrl, user, password)) {
            refs = ReferenceData.load(Path.of(env("REF_DIR", "_dim_out")), c);
        }
        OrderNormalizer normalizer = new OrderNormalizer(refs, timeScale, Clock.systemUTC());
        Supplier<OrderRegistry> registries = () -> {
            try {
                return new JdbcOrderRegistry(DriverManager.getConnection(jdbcUrl, user, password));
            } catch (SQLException e) {
                throw new IllegalStateException("Không kết nối được Postgres", e);
            }
        };

        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, env("APPLICATION_ID", "kltn-normalizer"));
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, env("KAFKA_BOOTSTRAP", "localhost:9092"));
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        p.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class);
        p.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

        KafkaStreams streams = new KafkaStreams(topology(normalizer, registries), p);
        // lỗi Postgres / Kafka tạm thời: thay luồng mới, task chạy lại từ offset đã commit
        streams.setUncaughtExceptionHandler(e -> {
            LOG.error("Luồng xử lý lỗi, khởi động lại luồng", e);
            return StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        LOG.info("Normalizer: TIME_SCALE={}, {}", timeScale, jdbcUrl);
        streams.start();
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
