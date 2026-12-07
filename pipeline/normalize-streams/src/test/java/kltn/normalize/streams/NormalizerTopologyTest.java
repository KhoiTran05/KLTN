package kltn.normalize.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import kltn.normalize.order.Json;
import kltn.normalize.order.Merchant;
import kltn.normalize.order.OrderNormalizer;
import kltn.normalize.order.OrderRegistry;
import kltn.normalize.order.OrderRegistry.Registered;
import kltn.normalize.order.ReferenceData;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.SlaConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Định tuyến của topology: kênh vào → canonical / DLQ, khóa ra, khử trùng qua sổ, bỏ bản ghi hỏng. */
class NormalizerTopologyTest {

    private static final Path CORE = Path.of(System.getProperty("kltn.coreTestResources"));

    private final Map<String, Registered> registry = new ConcurrentHashMap<>();
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> oms, partner;
    private TestOutputTopic<String, String> canonical, dlq;

    @BeforeEach
    void setUp() throws IOException {
        JsonNode pricing = read("pricing_cases.json");
        List<PricingRule> rules = List.of(Json.MAPPER.treeToValue(pricing.get("rules"), PricingRule[].class));
        List<SlaConfig> sla = List.of(Json.MAPPER.treeToValue(pricing.get("sla"), SlaConfig[].class));
        Map<String, Merchant> merchants = Map.of(
                "MER_000845", new Merchant("MER_000845", "Shop Mỹ Phẩm Hoa Mai", "0987654321",
                        "Số 12 ngõ 45 phố Huế, Phường Hai Bà Trưng, Hà Nội", "P01", "P01_W00256", "BC_P01_0001", 0.1, "ACTIVE"),
                "MER_001203", new Merchant("MER_001203", "Gia Dụng Minh Tâm (Shopee)", "0909111222",
                        "88 Lê Văn Việt, Phường Tăng Nhơn Phú, TP.HCM", "P79", "P79_W26842", "BC_P79_1410", 0.0, "ACTIVE"));
        ReferenceData refs = ReferenceData.load(Path.of(System.getProperty("kltn.refDir")), merchants, rules, sla);
        OrderRegistry inMemory = (m, ref, candidate) -> registry.putIfAbsent(m + "/" + ref, candidate);

        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        p.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG, LogAndContinueExceptionHandler.class);
        driver = new TopologyTestDriver(
                NormalizerApp.topology(new OrderNormalizer(refs, 1.0, Clock.systemUTC()), () -> inMemory), p);
        StringSerializer ser = new StringSerializer();
        StringDeserializer de = new StringDeserializer();
        oms = driver.createInputTopic(NormalizerApp.TOPIC_OMS_ORDERS, ser, ser);
        partner = driver.createInputTopic(NormalizerApp.TOPIC_PARTNER_RAW, ser, ser);
        canonical = driver.createOutputTopic(NormalizerApp.TOPIC_CANONICAL, de, de);
        dlq = driver.createOutputTopic(NormalizerApp.TOPIC_DLQ, de, de);
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void omsInsertAndUpdateGoToCanonical() throws IOException {
        oms.pipeInput("{\"shipment_id\":\"VTP26101800001238\"}", text("samples/oms_insert.json"));
        oms.pipeInput("{\"shipment_id\":\"VTP26101800001238\"}", text("samples/oms_update.json"));
        List<KeyValue<String, String>> out = canonical.readKeyValuesToList();
        assertEquals(List.of("VTP26101800001238", "VTP26101800001238"), out.stream().map(kv -> kv.key).toList());
        assertEquals("order_created", field(out.get(0).value, "event_type"));
        assertEquals("order_updated", field(out.get(1).value, "event_type"));
        assertTrue(dlq.isEmpty());
        assertEquals("VTP26101800001238", registry.get("MER_000845/HM-20261018-0311").shipmentId());
    }

    /** Hai request khác nhau cho cùng một đơn sàn → request sau vào DLQ; đọc lại chính bản ghi đầu thì không. */
    @Test
    void duplicatePartnerOrderGoesToDlq() throws IOException {
        String first = text("samples/shopee.json");
        ObjectNode second = (ObjectNode) Json.MAPPER.readTree(first);
        second.put("shipment_id", "VTP26101800001999").put("request_id", "req_resent01");

        partner.pipeInput(null, first);
        partner.pipeInput(null, second.toString());
        partner.pipeInput(null, first);   // xử lý lại (vd task chạy lại sau lỗi)

        List<KeyValue<String, String>> ok = canonical.readKeyValuesToList();
        assertEquals(2, ok.size());
        assertEquals(field(ok.get(0).value, "event_id"), field(ok.get(1).value, "event_id"));
        KeyValue<String, String> rejected = dlq.readKeyValue();
        assertEquals("shopee:req_resent01", rejected.key);
        assertEquals("VTP26101800001246", field(rejected.value, "duplicate_of"));
        assertEquals("[\"CROSS_CHANNEL_DUPLICATE\"]", Json.MAPPER.readTree(rejected.value).get("errors").toString());
        assertTrue(dlq.isEmpty());
    }

    /** Bản ghi không phải JSON bị bỏ qua (LogAndContinue), bản ghi sau vẫn được xử lý. */
    @Test
    void skipsUnreadableRecords() throws IOException {
        partner.pipeInput(null, "{không phải json");
        partner.pipeInput(null, text("samples/shopee.json"));
        assertEquals("VTP26101800001246", canonical.readKeyValue().key);
    }

    private static String field(String json, String name) throws IOException {
        return Json.MAPPER.readTree(json).path(name).asText();
    }

    private static String text(String resource) throws IOException {
        return Files.readString(CORE.resolve(resource), StandardCharsets.UTF_8);
    }

    private static JsonNode read(String resource) throws IOException {
        return Json.MAPPER.readTree(text(resource));
    }
}
