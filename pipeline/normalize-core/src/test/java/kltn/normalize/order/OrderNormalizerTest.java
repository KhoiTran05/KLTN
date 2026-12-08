package kltn.normalize.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import kltn.normalize.order.OrderRegistry.Registered;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.Normalized.OrderCancelled;
import kltn.normalize.order.Normalized.OrderCreated;
import kltn.normalize.order.Normalized.OrderUpdated;
import kltn.normalize.pricing.Pricing;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.Quote;
import kltn.normalize.pricing.SlaConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Ví dụ của docs/data_samples.md: §1.3 (CDC OMS) → §4 (đơn chuẩn), §2.1–§2.4 (Shopee, TikTok Shop).
 * Bảng giá / SLA lấy từ `pricing_cases.json` (sinh từ bản Python), bảng S9 từ `_dim_out/`, merchant chép
 * từ `oms_seed.build_merchants`.
 */
class OrderNormalizerTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-10-18T04:00:00Z"), ZoneOffset.UTC);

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

    /** Đơn OMS trùng khóa nghiệp vụ với đơn sàn ghi trước: vẫn nhận (OMS là hệ thống gốc), chỉ cảnh báo. */
    @Test
    void omsDuplicateIsAcceptedWithWarning() throws IOException {
        Map<String, Registered> registry = new HashMap<>();
        registry.put("MER_000845/HM-20261018-0311", new Registered("VTP26101800000999", "PARTNER_API",
                "shopee:req_00000001"));
        OrderCreated o = (OrderCreated) normalizer.fromOmsCdc(read("/samples/oms_insert.json"),
                (m, ref, candidate) -> registry.putIfAbsent(m + "/" + ref, candidate));
        assertEquals("VTP26101800001238", o.shipmentId());
        assertEquals(List.of("CROSS_CHANNEL_DUPLICATE(duplicate_of=VTP26101800000999)"), o.dqWarnings());
        assertEquals("PARTNER_API", registry.get("MER_000845/HM-20261018-0311").sourceChannel());   // sổ giữ đơn đầu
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

    /** Lỗi cứng trên đơn TikTok §2.2 (mẫu sạch) sửa một vài trường. */
    @Test
    void otherHardErrors() throws IOException {
        assertEquals(List.of(), errors(env -> { }));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_MERCHANT), errors(env -> env.put("merchant_id", "MER_000999")));   // SUSPENDED
        assertEquals(List.of(OrderNormalizer.UNKNOWN_MERCHANT), errors(env -> env.put("merchant_id", "MER_404404")));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_SERVICE), errors(env -> payload(env).put("shippingService", "Hỏa tốc")));
        assertEquals(List.of(OrderNormalizer.UNKNOWN_PROVINCE), errors(env -> receiverAddress(env).put("province", "Atlantis")));
        assertEquals(List.of(OrderNormalizer.MISSING_FIELD), errors(env -> receiver(env).put("contactName", "")));
        assertEquals(List.of(OrderNormalizer.MISSING_FIELD), errors(env -> receiver(env).put("contactPhone", "")));
        assertEquals(List.of(OrderNormalizer.NON_POSITIVE_WEIGHT),
                errors(env -> ((ObjectNode) payload(env).get("package")).put("weightGram", "0")));
        assertEquals(List.of(OrderNormalizer.NEGATIVE_COD),
                errors(env -> ((ObjectNode) payload(env).get("codAmount")).put("amount", "-350000")));
        // ghi mọi lỗi tìm được
        assertEquals(List.of(OrderNormalizer.UNKNOWN_SERVICE, OrderNormalizer.MISSING_FIELD, OrderNormalizer.INVALID_PHONE),
                errors(env -> {
                    payload(env).put("shippingService", "Hỏa tốc");
                    receiver(env).put("contactName", "").put("contactPhone", "09123");
                }));
    }

    /** Không tra được xã (tên mơ hồ khi bỏ dấu): vẫn nhận đơn, cảnh báo, báo giá theo cấp tỉnh. */
    @Test
    void wardUnresolved() throws IOException {
        ObjectNode env = (ObjectNode) read("/samples/tiktok.json");
        receiverAddress(env).put("line1", "12 Lê Lợi").put("ward", "Tam Dan").put("district", "Phu Ninh")
                .put("province", "Quang Nam");
        OrderCreated o = (OrderCreated) normalizer.fromPartner(env, OrderRegistry.NONE);
        assertEquals(List.of(OrderNormalizer.WARD_UNRESOLVED), o.dqWarnings());
        assertNull(o.receiver().wardId());
        assertEquals("P48", o.receiver().provinceId());   // Quảng Nam cũ nay thuộc Đà Nẵng
        assertNull(o.deliveryFacilityId());
        assertEquals("INTER_PROVINCE", o.zoneType());   // shop ở Hà Nội
    }

    // ---- tiện ích

    private static List<String> errors(Consumer<ObjectNode> change) throws IOException {
        ObjectNode env = (ObjectNode) read("/samples/tiktok.json");
        change.accept(env);
        Normalized n = normalizer.fromPartner(env, OrderRegistry.NONE);
        return n instanceof Dlq d ? d.errors() : new ArrayList<>();
    }

    private static ObjectNode payload(ObjectNode env) {
        return (ObjectNode) env.get("payload");
    }

    private static ObjectNode receiver(ObjectNode env) {
        return (ObjectNode) payload(env).get("receiver");
    }

    private static ObjectNode receiverAddress(ObjectNode env) {
        return (ObjectNode) receiver(env).get("address");
    }

    private static JsonNode read(String resource) throws IOException {
        try (InputStream in = OrderNormalizerTest.class.getResourceAsStream(resource)) {
            return Json.MAPPER.readTree(in);
        }
    }
}
