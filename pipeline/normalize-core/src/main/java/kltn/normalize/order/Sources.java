package kltn.normalize.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.util.Map;
import kltn.normalize.address.AddressResolver;
import kltn.normalize.order.Normalized.Fees;
import kltn.normalize.order.SourceOrder.SourceParty;

/**
 * Map 4 dạng nguồn về {@link SourceOrder} (docs/data_samples.md §1.3, §2.1–§2.4, §3.1–§3.2).
 * Chỉ đổi chỗ / đổi đơn vị, không kiểm tra; giá trị lạ để nguyên cho bước chuẩn hóa và DQ.
 */
final class Sources {

    static final String BULK_UPLOAD = "BULK_UPLOAD";
    static final String PARTNER_API = "PARTNER_API";

    /** Người trả cước theo cách ghi của từng kênh (khóa đã chuẩn hóa). */
    private static final Map<String, String> FEE_PAYER = Map.of(
            "sender", "SENDER", "seller", "SENDER", "nguoigui", "SENDER",
            "receiver", "RECEIVER", "buyer", "RECEIVER", "nguoinhan", "RECEIVER");

    private Sources() {
    }

    /** Một dòng bảng OMS `orders` ({@code after} của bản ghi CDC). */
    static SourceOrder omsRow(JsonNode r, String sourceRef, JsonNode raw) {
        return new SourceOrder(
                text(r, "source_channel"), sourceRef, null, text(r, "shipment_id"),
                text(r, "merchant_id"), text(r, "merchant_order_ref"), text(r, "service_type_id"),
                time(r.path("created_at")),
                new SourceParty(text(r, "sender_name"), text(r, "sender_phone"), text(r, "sender_address"),
                        text(r, "sender_province_id"), text(r, "sender_ward_id"), null, null, null),
                new SourceParty(text(r, "receiver_name"), text(r, "receiver_phone"), text(r, "receiver_address"),
                        text(r, "receiver_province_id"), text(r, "receiver_ward_id"), null, null, null),
                text(r, "item_category"), intOrNull(r.path("item_quantity")), r.path("is_fragile").asBoolean(false),
                longOrNull(r.path("weight_gram")), intOrNull(r.path("length_cm")), intOrNull(r.path("width_cm")),
                intOrNull(r.path("height_cm")), longOrNull(r.path("declared_value_vnd")),
                longOrNull(r.path("cod_amount_vnd")), feePayer(text(r, "fee_payer")),
                text(r, "pickup_facility_id"), text(r, "delivery_facility_id"),
                fees(r), time(r.path("promised_delivery_at")), raw);
    }

    /** Bản ghi gateway ghi vào `partner.orders.raw`: envelope + body request gốc của Shopee / TikTok Shop. */
    static SourceOrder partner(JsonNode env) {
        JsonNode p = env.path("payload");
        String schema = env.path("partner_schema").asText();
        String sourceRef = schema.substring(0, schema.indexOf('.')) + ":" + text(env, "request_id");
        SourceParty sender, receiver;
        Long weight, cod, declared;
        Integer l, w, h, qty = 0;
        String service, payer;
        if (schema.startsWith("shopee")) {
            JsonNode s = p.path("pickup"), r = p.path("recipient"), parcel = p.path("parcel");
            JsonNode d = parcel.path("dimension_cm");
            sender = new SourceParty(text(s, "name"), text(s, "phone"), text(s, "full_address"), null, null,
                    null, null, null);
            receiver = new SourceParty(text(r, "name"), text(r, "phone"), text(r, "full_address"), null, null,
                    text(r, "city"), text(r, "district"), text(r, "ward"));
            JsonNode kg = parcel.path("weight_kg");
            weight = kg.isNumber() ? (long) Math.rint(kg.asDouble() * 1000) : null;   // round() của gateway
            l = intOrNull(d.path("l"));
            w = intOrNull(d.path("w"));
            h = intOrNull(d.path("h"));
            for (JsonNode item : parcel.path("items")) {
                qty += item.path("qty").asInt();
            }
            cod = longOrNull(p.path("cod_amount"));
            declared = longOrNull(p.path("item_value"));
            service = text(p, "service_code");
            payer = text(p, "fee_paid_by");
        } else {
            JsonNode s = p.path("sender"), r = p.path("receiver"), pkg = p.path("package");
            JsonNode a = r.path("address");
            sender = new SourceParty(text(s, "contactName"), text(s, "contactPhone"),
                    joinAddress(s.path("address")), null, null, null, null, null);
            receiver = new SourceParty(text(r, "contactName"), text(r, "contactPhone"), text(a, "line1"), null, null,
                    text(a, "province"), text(a, "district"), text(a, "ward"));
            weight = longOrNull(pkg.path("weightGram"));
            l = intOrNull(pkg.path("lengthCm"));
            w = intOrNull(pkg.path("widthCm"));
            h = intOrNull(pkg.path("heightCm"));
            for (JsonNode item : p.path("items")) {
                qty += item.path("quantity").asInt();
            }
            cod = longOrNull(p.path("codAmount").path("amount"));
            declared = longOrNull(p.path("declaredValue").path("amount"));
            service = text(p, "shippingService");
            payer = text(p, "payer");
        }
        return new SourceOrder(
                PARTNER_API, sourceRef, text(env, "partner_id"), text(env, "shipment_id"),
                text(env, "merchant_id"), text(env, "partner_order_ref"), service, time(env.path("event_time")),
                sender, receiver, null, qty, false, weight, l, w, h, declared, cod, feePayer(payer),
                null, null, fees(env.path("quote")), time(env.path("promised_delivery_at")), env);
    }

    /** Một dòng CSV của shop (header tiếng Việt, §3.1). File không có cột người gửi: người gửi là shop. */
    static SourceOrder bulkRow(BulkRow row) {
        Map<String, String> c = row.raw();
        return new SourceOrder(
                BULK_UPLOAD, row.filePath() + "#row=" + row.rowNo(), null, null,
                row.merchantId(), blankToNull(c.get("Mã đơn shop")), c.get("Dịch vụ"), row.uploadedAt(),
                new SourceParty(null, null, null, null, null, null, null, null),
                new SourceParty(c.get("Tên người nhận"), c.get("SĐT người nhận"), c.get("Địa chỉ người nhận"),
                        null, null, c.get("Tỉnh/Thành phố"), c.get("Quận/Huyện"), c.get("Phường/Xã")),
                null, intOrNull(c.get("Số lượng")), false,
                longOrNull(c.get("Khối lượng (gram)")), intOrNull(c.get("Dài (cm)")), intOrNull(c.get("Rộng (cm)")),
                intOrNull(c.get("Cao (cm)")), longOrNull(c.get("Giá trị hàng")), longOrNull(c.get("Tiền thu hộ (COD)")),
                feePayer(c.get("Người trả cước")), null, null, null, null, Json.MAPPER.valueToTree(row));
    }

    /** Báo giá ghi theo tên cột của bảng `orders` / `quote` của gateway; null nếu không có. */
    private static Fees fees(JsonNode n) {
        if (n.path("total_fee_vnd").isMissingNode()) {
            return null;
        }
        try {
            return Json.MAPPER.treeToValue(n, Fees.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Báo giá không đọc được: " + n, e);
        }
    }

    private static String feePayer(String raw) {
        return raw == null ? null : FEE_PAYER.get(AddressResolver.normalize(raw));
    }

    private static String joinAddress(JsonNode a) {
        StringBuilder out = new StringBuilder();
        for (String f : new String[] {"line1", "ward", "district", "province"}) {
            String v = text(a, f);
            if (v != null && !v.isBlank()) {
                out.append(out.isEmpty() ? "" : ", ").append(v);
            }
        }
        return out.toString();
    }

    static String text(JsonNode n, String field) {
        JsonNode v = n.path(field);
        return v.isMissingNode() || v.isNull() ? null : v.asText();
    }

    /** Thời gian ISO có offset (Debezium ZonedTimestamp, `...Z` hoặc `+07:00`), đổi về giờ Việt Nam. */
    static OffsetDateTime time(JsonNode n) {
        return n.isMissingNode() || n.isNull() ? null
                : OffsetDateTime.parse(n.asText()).withOffsetSameInstant(OrderNormalizer.VN);
    }

    private static Long longOrNull(JsonNode n) {
        if (n.isMissingNode() || n.isNull()) {
            return null;
        }
        return n.isIntegralNumber() ? Long.valueOf(n.asLong()) : longOrNull(n.asText());
    }

    private static Integer intOrNull(JsonNode n) {
        Long v = longOrNull(n);
        return v == null ? null : Math.toIntExact(v);
    }

    /** Ô trống hoặc không phải số nguyên → null. */
    private static Long longOrNull(String s) {
        try {
            return s == null || s.isBlank() ? null : Long.valueOf(s.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Integer intOrNull(String s) {
        Long v = longOrNull(s);
        return v == null ? null : Math.toIntExact(v);
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }
}
