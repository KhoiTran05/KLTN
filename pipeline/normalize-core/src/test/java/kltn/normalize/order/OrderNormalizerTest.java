package kltn.normalize.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import kltn.normalize.order.OrderRegistry.Registered;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.Normalized.OrderCancelled;
import kltn.normalize.order.Normalized.OrderCreated;
import kltn.normalize.order.Normalized.OrderUpdated;
import kltn.normalize.pricing.Pricing;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.Quote;
import kltn.normalize.pricing.SlaConfig;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Ví dụ của docs/data_samples.md: §1.3 (CDC OMS) → §4 (đơn chuẩn), §2.1–§2.4 (Shopee, TikTok Shop),
 * §3.1 (file CSV 6 dòng). Bảng giá / SLA lấy từ `pricing_cases.json` (sinh từ bản Python), bảng S9
 * từ `_dim_out/`, merchant chép từ `oms_seed.build_merchants`.
 */
class OrderNormalizerTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-10-18T04:00:00Z"), ZoneOffset.UTC);
    private static final OffsetDateTime UPLOADED_AT = OffsetDateTime.parse("2026-10-18T11:00:12+07:00");
    private static final String CSV_PATH = "landing/bulk_orders/MER_002210/2026-10-18/MER_002210_20261018_110012.csv";

    private static List<PricingRule> rules;
    private static OrderNormalizer normalizer;

    @BeforeAll
    static void load() throws IOException {
        JsonNode pricing = read("/pricing_cases.json");
        rules = List.of(Json.MAPPER.treeToValue(pricing.get("rules"), PricingRule[].class));
        List<SlaConfig> sla = List.of(Json.MAPPER.treeToValue(pricing.get("sla"), SlaConfig[].class));
        Map<String, Merchant> merchants = new HashMap<>();
        for (Merchant m : List.of(
                new Merchant("MER_000845", "Shop Mỹ Phẩm Hoa Mai", "0987654321",
                        "Số 12 ngõ 45 phố Huế, Phường Hai Bà Trưng, Hà Nội", "P01", "P01_W00256", "BC_P01_0001", 0.1, "ACTIVE"),
                new Merchant("MER_001203", "Gia Dụng Minh Tâm (Shopee)", "0909111222",
                        "88 Lê Văn Việt, Phường Tăng Nhơn Phú, TP.HCM", "P79", "P79_W26842", "BC_P79_1410", 0.0, "ACTIVE"),
                new Merchant("MER_002210", "Thời Trang Linh Chi", "0912000210",
                        "25 Trần Phú, Phường Hải Châu, Đà Nẵng", "P48", "P48_W20242", "BC_P48_0974", 0.0, "ACTIVE"),
                new Merchant("MER_000999", "Shop Tạm Ngưng", "0912000999",
                        "1 Lê Lợi, Phường Sài Gòn, TP.HCM", "P79", "P79_W26740", "BC_P79_1499", 0.0, "SUSPENDED"))) {
            merchants.put(m.merchantId(), m);
        }
        ReferenceData refs = ReferenceData.load(Path.of(System.getProperty("kltn.refDir")), merchants, rules, sla);
        normalizer = new OrderNormalizer(refs, 1.0, CLOCK);
    }

    /** §1.3 → §4: bản ghi CDC INSERT ra đúng đơn chuẩn trong docs (trừ event_id, processing_time). */
    @Test
    void omsInsertMatchesCanonicalExample() throws IOException {
        Normalized out = normalizer.fromOmsCdc(read("/samples/oms_insert.json"), OrderRegistry.NONE);
        assertInstanceOf(OrderCreated.class, out);
        ObjectNode actual = (ObjectNode) Json.MAPPER.readTree(Json.MAPPER.writeValueAsString(out));
        ObjectNode expected = (ObjectNode) read("/samples/canonical_oms.json");
        for (ObjectNode n : List.of(actual, expected)) {
            n.remove(List.of("event_id", "processing_time"));
        }
        assertEquals(expected, actual, actual.toPrettyString());
    }

    @Test
    void omsUpdateAndCancel() throws IOException {
        OrderUpdated upd = (OrderUpdated) normalizer.fromOmsCdc(read("/samples/oms_update.json"), OrderRegistry.NONE);
        assertEquals("order_updated", upd.eventType());
        assertEquals(OffsetDateTime.parse("2026-10-19T08:30:00+07:00"), upd.eventTime());
        assertEquals("{\"receiver.phone\":{\"old\":\"0912345678\",\"new\":\"0938112233\"}}",
                Json.MAPPER.writeValueAsString(upd.changedFields()));

        ObjectNode cancel = (ObjectNode) read("/samples/oms_update.json");
        ((ObjectNode) cancel.get("before")).put("status", "CREATED").remove("receiver_phone");
        ((ObjectNode) cancel.get("after")).put("status", "CANCELLED").put("cancel_reason", "MERCHANT_REQUEST")
                .remove("receiver_phone");
        OrderCancelled c = (OrderCancelled) normalizer.fromOmsCdc(cancel, OrderRegistry.NONE);
        assertEquals("MERCHANT_REQUEST", c.cancelReason());
        assertEquals("VTP26101800001238", c.key());

        // UPDATE chỉ đổi updated_at thì không phát sự kiện
        ObjectNode touch = (ObjectNode) read("/samples/oms_update.json");
        ((ObjectNode) touch.get("after")).put("receiver_phone", "0912345678");
        assertNull(normalizer.fromOmsCdc(touch, OrderRegistry.NONE));
    }

    /** Đơn OMS trùng khóa nghiệp vụ với dòng S3 ghi trước: vẫn nhận (OMS là hệ thống gốc), chỉ cảnh báo. */
    @Test
    void omsDuplicateIsAcceptedWithWarning() throws IOException {
        Map<String, Registered> registry = new HashMap<>();
        registry.put("MER_000845/HM-20261018-0311", new Registered("VTP26101800000999", "BULK_UPLOAD",
                "landing/bulk_orders/MER_000845/2026-10-18/MER_000845_20261018_080000.csv#row=1"));
        OrderCreated o = (OrderCreated) normalizer.fromOmsCdc(read("/samples/oms_insert.json"),
                (m, ref, candidate) -> registry.putIfAbsent(m + "/" + ref, candidate));
        assertEquals("VTP26101800001238", o.shipmentId());
        assertEquals(List.of("CROSS_CHANNEL_DUPLICATE(duplicate_of=VTP26101800000999)"), o.dqWarnings());
        assertEquals("BULK_UPLOAD", registry.get("MER_000845/HM-20261018-0311").sourceChannel());   // sổ giữ đơn đầu
    }

    /** §2.1 + §2.3 + §2.4: địa chỉ cũ "P. Nam Dương, Q. Hải Châu" → Phường Hải Châu (mới), cước khớp gateway. */
    @Test
    void shopeeLegacyAddress() throws IOException {
        OrderCreated o = (OrderCreated) normalizer.fromPartner(read("/samples/shopee.json"), OrderRegistry.NONE);
        System.out.println("Shopee §2.1 → " + Json.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(o));
        assertEquals("VTP26101800001246", o.shipmentId());
        assertEquals("SHOPEE", o.partnerId());
        assertEquals("shopee:req_7f3a9b22", o.sourceRef());
        assertEquals("EXPRESS", o.serviceTypeId());
        assertEquals("0905333444", o.receiver().phone());
        assertEquals("0909111222", o.sender().phone());
        assertEquals("P48_W20242", o.receiver().wardId());
        assertEquals("LEGACY", o.receiver().addressScheme());
        assertEquals("P48_D492_W20242", o.receiver().legacyWardId());
        assertEquals("RECEIVER", o.feePayer());
        assertEquals(800, o.parcel().weightGram());
        assertEquals(750, o.parcel().volumetricWeightGram());
        assertEquals(800, o.parcel().chargedWeightGram());
        assertEquals("INTER_PROVINCE", o.zoneType());
        assertEquals("MATCH", o.feeCheck().status());
        assertEquals(List.of(), o.dqFlags());
        assertEquals("BC_P79_1410", o.pickupFacilityId());
        assertEquals("BC_P48_1033", o.deliveryFacilityId());   // ref_ward_delivery_facility
        assertEquals(List.of(OrderNormalizer.PHONE_NORMALIZED, "ADDRESS_FUZZY_MATCH(score=0.9)"), o.dqWarnings());
    }

    /** §2.2 + ví dụ lệch cước §4: báo giá theo bảng giá đã hết hiệu lực → FEE_MISMATCH. */
    @Test
    void tiktokStalePricing() throws IOException {
        ObjectNode env = (ObjectNode) read("/samples/tiktok.json");
        OrderCreated clean = (OrderCreated) normalizer.fromPartner(env, OrderRegistry.NONE);
        System.out.println("TikTok §2.2 → " + Json.MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(clean));
        assertEquals("SENDER", clean.feePayer());
        assertEquals(650, clean.parcel().weightGram());
        assertEquals(2, clean.parcel().itemQuantity());

        // như faulty_quote("STALE_PRICING_VERSION"): báo giá theo quy tắc có hiệu lực trước PV2026_10
        PricingRule current = Pricing.findRule(rules, "STANDARD", clean.zoneType(), clean.eventTime());
        PricingRule stale = Pricing.findRule(rules, "STANDARD", clean.zoneType(), current.effectiveFrom().minusSeconds(1));
        Quote q = Pricing.quote(stale, clean.zoneType(), 650, 20, 15, 8, 350_000L, 350_000, 0.1);
        env.set("quote", Json.MAPPER.valueToTree(q));
        OrderCreated o = (OrderCreated) normalizer.fromPartner(env, OrderRegistry.NONE);
        assertEquals("PV2026_07", o.quote().pricingVersion());
        assertEquals("PV2026_10", o.feeCheck().expectedPricingVersion());
        assertEquals(clean.quote().totalFeeVnd(), o.feeCheck().expectedTotalFeeVnd());
        assertEquals(q.totalFeeVnd() - clean.quote().totalFeeVnd(), o.feeCheck().deltaVnd());
        assertEquals("MISMATCH", o.feeCheck().status());
        assertEquals(List.of(OrderNormalizer.FEE_MISMATCH), o.dqFlags());
    }

    /** §3.1: 2 dòng được nhận, 4 dòng bị từ chối đúng mã lỗi. */
    @Test
    void bulkFileExample() throws IOException {
        Map<Integer, Normalized> out = runBulkFile(oneOmsOrder());
        out.forEach((row, n) -> System.out.println("CSV dòng " + row + " → " + n));

        OrderCreated r1 = (OrderCreated) out.get(1);
        assertEquals("VTP26101800090001", r1.shipmentId());
        assertEquals(CSV_PATH + "#row=1", r1.sourceRef());
        assertEquals("ECONOMY", r1.serviceTypeId());
        assertEquals("Thời Trang Linh Chi", r1.sender().name());   // người gửi = shop của file
        assertEquals("P48_W20242", r1.sender().wardId());
        assertEquals("BC_P48_0974", r1.pickupFacilityId());
        assertEquals("LEGACY", r1.receiver().addressScheme());
        assertEquals("MATCH", r1.feeCheck().status());   // S3 không có báo giá nguồn: báo giá = báo giá tính lại
        assertEquals(Pricing.promisedDeliveryAt(UPLOADED_AT, slaOf(r1), 1.0), r1.promisedDeliveryAt());

        OrderCreated r2 = (OrderCreated) out.get(2);
        assertEquals("0912000999", r2.receiver().phone());   // "84 912 000 999"
        assertEquals("EXPRESS", r2.serviceTypeId());   // "Nhanh"
        assertEquals("RECEIVER", r2.feePayer());
        assertEquals("P79", r2.receiver().provinceId());   // TP HCM / Q10 / P.10
        assertEquals("LEGACY", r2.receiver().addressScheme());
        assertEquals(List.of(OrderNormalizer.PHONE_NORMALIZED, "ADDRESS_FUZZY_MATCH(score=0.9)"), r2.dqWarnings());

        Dlq r3 = (Dlq) out.get(3);
        assertEquals(List.of(OrderNormalizer.INVALID_PHONE), r3.errors());
        // "xã Hòa Tiến" tách được từ địa chỉ tự do (docs ghi WARD_UNRESOLVED)
        assertEquals(List.of("ADDRESS_FUZZY_MATCH(score=0.8)"), r3.dqWarnings());
        assertEquals(OrderNormalizer.STAGE, r3.stage());
        assertEquals(List.of(OrderNormalizer.NON_POSITIVE_WEIGHT), ((Dlq) out.get(4)).errors());
        assertEquals(List.of(OrderNormalizer.NEGATIVE_COD), ((Dlq) out.get(5)).errors());
        Dlq r6 = (Dlq) out.get(6);
        assertEquals(List.of(OrderNormalizer.CROSS_CHANNEL_DUPLICATE), r6.errors());
        assertEquals("VTP26101700009915", r6.duplicateOf());
        assertEquals("Võ Thị Mai", r6.raw().path("raw").path("Tên người nhận").asText());
    }

    /** Chạy lại cùng file (sổ đã có các dòng lần trước): dùng lại mã cũ, cùng event_id; dòng trùng vẫn bị từ chối. */
    @Test
    void bulkRerunIsIdempotent() throws IOException {
        Map<String, Registered> registry = oneOmsOrder();
        Map<Integer, Normalized> first = runBulkFile(registry);
        assertEquals(3, registry.size());   // đơn OMS + 2 dòng được nhận
        Map<Integer, Normalized> again = runBulkFile(registry);
        assertEquals(((OrderCreated) first.get(1)).shipmentId(), ((OrderCreated) again.get(1)).shipmentId());
        assertEquals(((OrderCreated) first.get(2)).eventId(), ((OrderCreated) again.get(2)).eventId());
        assertEquals(((Dlq) first.get(6)).dlqId(), ((Dlq) again.get(6)).dlqId());
        assertEquals(List.of(OrderNormalizer.CROSS_CHANNEL_DUPLICATE), ((Dlq) again.get(6)).errors());
    }

    @Test
    void otherHardErrors() {
        Map<String, String> ok = bulkRow("Phạm Minh Anh", "0934567890", "45 Lý Thường Kiệt", "Đà Nẵng", "Tiết kiệm");
        assertEquals(List.of(), errors("MER_002210", ok));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_MERCHANT), errors("MER_000999", ok));   // SUSPENDED
        assertEquals(List.of(OrderNormalizer.UNKNOWN_MERCHANT), errors("MER_404404", ok));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_SERVICE),
                errors("MER_002210", bulkRow("A", "0934567890", "45 Lý Thường Kiệt", "Đà Nẵng", "Hỏa tốc")));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_PROVINCE),
                errors("MER_002210", bulkRow("A", "0934567890", "45 Lý Thường Kiệt", "Atlantis", "Tiết kiệm")));
        assertEquals(List.of(OrderNormalizer.MISSING_FIELD),
                errors("MER_002210", bulkRow("", "0934567890", "45 Lý Thường Kiệt", "Đà Nẵng", "Tiết kiệm")));
        assertEquals(List.of(OrderNormalizer.MISSING_FIELD),
                errors("MER_002210", bulkRow("A", "", "45 Lý Thường Kiệt", "Đà Nẵng", "Tiết kiệm")));
        // ghi mọi lỗi tìm được
        assertEquals(List.of(OrderNormalizer.UNKNOWN_SERVICE, OrderNormalizer.MISSING_FIELD, OrderNormalizer.INVALID_PHONE),
                errors("MER_002210", bulkRow("", "09123", "45 Lý Thường Kiệt", "Đà Nẵng", "Hỏa tốc")));
    }

    /** Không tra được xã (tên mơ hồ khi bỏ dấu): vẫn nhận đơn, cảnh báo, báo giá theo cấp tỉnh. */
    @Test
    void wardUnresolved() {
        Map<String, String> row = bulkRow("A", "0934567890", "12 Lê Lợi", "Quang Nam", "Tiết kiệm");
        row.put("Quận/Huyện", "Phu Ninh");
        row.put("Phường/Xã", "Tam Dan");
        OrderCreated o = (OrderCreated) normalizer.fromBulkRow(
                new BulkRow(CSV_PATH, "MER_002210", 1, UPLOADED_AT, row), OrderRegistry.NONE, () -> "VTP1");
        assertEquals(List.of(OrderNormalizer.WARD_UNRESOLVED), o.dqWarnings());
        assertNull(o.receiver().wardId());
        assertNull(o.deliveryFacilityId());
        assertEquals("SAME_PROVINCE", o.zoneType());   // Quảng Nam cũ nay thuộc Đà Nẵng, cùng tỉnh với shop
    }

    // ---- tiện ích

    private static Map<String, Registered> oneOmsOrder() {
        Map<String, Registered> registry = new HashMap<>();
        registry.put("MER_002210/LC-1017-088",
                new Registered("VTP26101700009915", "OMS_APP", "oms.public.orders@lsn:20117733"));
        return registry;
    }

    private static Map<Integer, Normalized> runBulkFile(Map<String, Registered> registry) throws IOException {
        AtomicInteger seq = new AtomicInteger(90_000);
        Supplier<String> ids = () -> Pricing.shipmentId(UPLOADED_AT, seq.incrementAndGet());
        Map<Integer, Normalized> out = new HashMap<>();
        try (InputStream in = OrderNormalizerTest.class.getResourceAsStream("/samples/MER_002210_20261018_110012.csv")) {
            for (CSVRecord r : CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build()
                    .parse(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                BulkRow row = new BulkRow(CSV_PATH, "MER_002210", Integer.parseInt(r.get("STT")), UPLOADED_AT, r.toMap());
                out.put(row.rowNo(), normalizer.fromBulkRow(row,
                        (m, ref, candidate) -> registry.putIfAbsent(m + "/" + ref, candidate), ids));
            }
        }
        return out;
    }

    private static Map<String, String> bulkRow(String name, String phone, String address, String province, String service) {
        Map<String, String> r = new HashMap<>(Map.of("Mã đơn shop", "T-1", "Tên người nhận", name, "SĐT người nhận", phone,
                "Địa chỉ người nhận", address, "Tỉnh/Thành phố", province, "Phường/Xã", "Hải Châu",
                "Khối lượng (gram)", "500", "Tiền thu hộ (COD)", "0", "Dịch vụ", service, "Người trả cước", "Người gửi"));
        return r;
    }

    private static List<String> errors(String merchantId, Map<String, String> row) {
        Normalized n = normalizer.fromBulkRow(new BulkRow(CSV_PATH, merchantId, 1, UPLOADED_AT, row),
                OrderRegistry.NONE, () -> "VTP1");
        return n instanceof Dlq d ? d.errors() : new ArrayList<>();
    }

    private static SlaConfig slaOf(OrderCreated o) throws IOException {
        for (SlaConfig s : Json.MAPPER.treeToValue(read("/pricing_cases.json").get("sla"), SlaConfig[].class)) {
            if (s.serviceTypeId().equals(o.serviceTypeId()) && s.zoneType().equals(o.zoneType())) {
                return s;
            }
        }
        throw new AssertionError();
    }

    private static JsonNode read(String resource) throws IOException {
        try (InputStream in = OrderNormalizerTest.class.getResourceAsStream(resource)) {
            return Json.MAPPER.readTree(in);
        }
    }
}
