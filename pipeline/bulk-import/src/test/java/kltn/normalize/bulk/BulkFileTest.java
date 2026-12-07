package kltn.normalize.bulk;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import kltn.normalize.bulk.BulkFile.Out;
import kltn.normalize.order.Json;
import kltn.normalize.order.Merchant;
import kltn.normalize.order.OrderNormalizer;
import kltn.normalize.order.OrderRegistry;
import kltn.normalize.order.OrderRegistry.Registered;
import kltn.normalize.order.ReferenceData;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.SlaConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** File mẫu docs/data_samples.md §3.1 → báo cáo import §3.3; chạy lại file không cấp mã vận đơn mới. */
class BulkFileTest {

    private static final Path CORE = Path.of(System.getProperty("kltn.coreTestResources"));
    private static final String KEY = "landing/bulk_orders/MER_002210/2026-10-18/MER_002210_20261018_110012.csv";
    private static final OffsetDateTime UPLOADED_AT = OffsetDateTime.parse("2026-10-18T11:00:12+07:00");

    private static OrderNormalizer normalizer;
    private static byte[] csv;

    @BeforeAll
    static void load() throws IOException {
        JsonNode pricing = Json.MAPPER.readTree(CORE.resolve("pricing_cases.json").toFile());
        List<PricingRule> rules = List.of(Json.MAPPER.treeToValue(pricing.get("rules"), PricingRule[].class));
        List<SlaConfig> sla = List.of(Json.MAPPER.treeToValue(pricing.get("sla"), SlaConfig[].class));
        Map<String, Merchant> merchants = Map.of("MER_002210", new Merchant("MER_002210", "Thời Trang Linh Chi",
                "0912000210", "25 Trần Phú, Phường Hải Châu, Đà Nẵng", "P48", "P48_W20242", "BC_P48_0974", 0.0, "ACTIVE"));
        ReferenceData refs = ReferenceData.load(Path.of(System.getProperty("kltn.refDir")), merchants, rules, sla);
        normalizer = new OrderNormalizer(refs, 1.0,
                Clock.fixed(Instant.parse("2026-10-18T04:02:40Z"), ZoneOffset.UTC));
        csv = Files.readAllBytes(CORE.resolve("samples/MER_002210_20261018_110012.csv"));
    }

    @Test
    void sampleFileReport() throws IOException {
        List<Out> out = run(registryWithOmsOrder(), new AtomicLong(1260));
        ImportReport report = ImportReport.of(KEY, "imp_20261018_110240", out.stream().map(Out::row).toList());
        assertEquals(Json.MAPPER.readTree(getClass().getResourceAsStream("/report_MER_002210_20261018_110012.json")),
                Json.MAPPER.readTree(Json.MAPPER.writeValueAsString(report)));
        // đơn nhận vào canonical theo mã vận đơn, dòng từ chối vào DLQ theo source_ref
        assertEquals(List.of(BulkFile.TOPIC_CANONICAL, BulkFile.TOPIC_CANONICAL, BulkFile.TOPIC_DLQ,
                BulkFile.TOPIC_DLQ, BulkFile.TOPIC_DLQ, BulkFile.TOPIC_DLQ), out.stream().map(Out::topic).toList());
        assertEquals("VTP26101800001261", out.get(0).key());
        assertEquals(KEY + "#row=3", out.get(2).key());
    }

    /** Chạy lại cả file: cùng mã vận đơn, cùng event_id, sổ không thêm dòng (sequence vẫn tăng nhưng bỏ phí). */
    @Test
    void rerunKeepsShipmentIds() throws IOException {
        Map<String, Registered> registry = registryWithOmsOrder();
        AtomicLong seq = new AtomicLong(1260);
        List<Out> first = run(registry, seq);
        int registered = registry.size();
        List<Out> second = run(registry, seq);
        assertEquals(3, registered);
        assertEquals(registered, registry.size());
        for (int i = 0; i < first.size(); i++) {
            assertEquals(first.get(i).row(), second.get(i).row());
            assertEquals(first.get(i).key(), second.get(i).key());
            assertEquals(Json.MAPPER.readTree(first.get(i).value()).path("event_id"),
                    Json.MAPPER.readTree(second.get(i).value()).path("event_id"));
        }
    }

    @Test
    void paths() {
        assertEquals("MER_002210", BulkFile.merchantId(KEY));
        assertEquals("reports/bulk_orders/MER_002210/2026-10-18/MER_002210_20261018_110012.json", BulkFile.reportKey(KEY));
    }

    private static List<Out> run(Map<String, Registered> registry, AtomicLong seq) throws IOException {
        OrderRegistry inMemory = (m, ref, candidate) -> registry.putIfAbsent(m + "/" + ref, candidate);
        return BulkFile.normalize(KEY, UPLOADED_AT, csv, normalizer, inMemory, seq::incrementAndGet);
    }

    /** Dòng 6 của file chép lại đơn shop đã tạo trên app OMS hôm trước. */
    private static Map<String, Registered> registryWithOmsOrder() {
        Map<String, Registered> registry = new HashMap<>();
        registry.put("MER_002210/LC-1017-088",
                new Registered("VTP26101700009915", "OMS_APP", "oms.public.orders@lsn:20117733"));
        return registry;
    }
}
