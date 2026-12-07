package kltn.normalize.order;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import kltn.normalize.address.AddressMatch;
import kltn.normalize.address.AddressResolver;
import kltn.normalize.order.OrderRegistry.Registered;
import kltn.normalize.order.Normalized.Change;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.Normalized.FeeCheck;
import kltn.normalize.order.Normalized.Fees;
import kltn.normalize.order.Normalized.OrderCancelled;
import kltn.normalize.order.Normalized.OrderCreated;
import kltn.normalize.order.Normalized.OrderUpdated;
import kltn.normalize.order.Normalized.Parcel;
import kltn.normalize.order.Normalized.Party;
import kltn.normalize.order.Normalized.SlaLegDeadlines;
import kltn.normalize.order.SourceOrder.SourceParty;
import kltn.normalize.pricing.Pricing;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.Quote;
import kltn.normalize.pricing.SlaConfig;

/**
 * Module chuẩn hóa đơn hàng dùng chung cho 3 kênh: map theo kênh → chuẩn hóa → kiểm tra DQ → làm giàu.
 *
 * <ul>
 *   <li>Chuẩn hóa: SĐT về dạng 0xxxxxxxxx; địa chỉ cũ / mới về ID địa giới mới; tên dịch vụ, người trả cước về mã.</li>
 *   <li>DQ cứng (→ DLQ, {@code stage = STANDARDIZATION}): {@value #MISSING_FIELD}, {@value #INVALID_PHONE},
 *       {@value #NON_POSITIVE_WEIGHT}, {@value #NEGATIVE_COD}, {@value #UNKNOWN_SERVICE},
 *       {@value #UNKNOWN_MERCHANT}, {@value #UNKNOWN_PROVINCE}, {@value #CROSS_CHANNEL_DUPLICATE}.
 *       Ghi mọi lỗi tìm được, không dừng ở lỗi đầu.</li>
 *   <li>DQ mềm (đơn vẫn được nhận): {@value #FEE_MISMATCH} trong {@code dq_flags}. Cảnh báo chuẩn hóa trong
 *       {@code dq_warnings}: {@value #PHONE_NORMALIZED} (SĐT người nhận phải sửa dạng),
 *       {@code ADDRESS_FUZZY_MATCH(score=…)} (xã khớp với điểm &lt; 1), {@value #WARD_UNRESOLVED}.</li>
 *   <li>Khử trùng qua {@link OrderRegistry}: đơn qua DQ được ghi vào sổ; khóa đã thuộc đơn khác → DLQ.</li>
 *   <li>Làm giàu: bưu cục lấy (merchant), bưu cục phát (ref_ward_delivery_facility), vùng giá,
 *       cân quy đổi, báo giá tính lại, deadline từng chặng SLA.</li>
 * </ul>
 *
 * <p>Kết quả chỉ phụ thuộc bản ghi vào và dữ liệu tham chiếu (trừ {@code processing_time}):
 * {@code event_id} / {@code dlq_id} sinh từ {@code source_ref}, nên xử lý lại cùng bản ghi ra cùng mã.
 */
public final class OrderNormalizer {

    public static final String SCHEMA_VERSION = "v2.0";
    public static final String STAGE = "STANDARDIZATION";
    static final ZoneOffset VN = ZoneOffset.ofHours(7);

    public static final String MISSING_FIELD = "MISSING_FIELD";
    public static final String INVALID_PHONE = "INVALID_PHONE";
    public static final String NON_POSITIVE_WEIGHT = "NON_POSITIVE_WEIGHT";
    public static final String NEGATIVE_COD = "NEGATIVE_COD";
    public static final String UNKNOWN_SERVICE = "UNKNOWN_SERVICE";
    public static final String UNKNOWN_MERCHANT = "UNKNOWN_MERCHANT";
    public static final String UNKNOWN_PROVINCE = "UNKNOWN_PROVINCE";
    public static final String CROSS_CHANNEL_DUPLICATE = "CROSS_CHANNEL_DUPLICATE";
    public static final String FEE_MISMATCH = "FEE_MISMATCH";
    public static final String WARD_UNRESOLVED = "WARD_UNRESOLVED";
    public static final String PHONE_NORMALIZED = "PHONE_NORMALIZED";
    public static final String ADDRESS_FUZZY_MATCH = "ADDRESS_FUZZY_MATCH";

    /** Giống gateway: bỏ khoảng trắng, dấu chấm, gạch; đầu +84 / 84 / 0, đầu số di động 3/5/7/8/9. */
    /** Kênh là hệ thống gốc của đơn: trùng khóa nghiệp vụ chỉ cảnh báo, không đưa vào DLQ. */
    private static final Set<String> SYSTEM_OF_RECORD = Set.of("OMS_WEB", "OMS_APP");

    private static final Pattern PHONE = Pattern.compile("(\\+?84|0)([35789]\\d{8})");
    private static final Pattern PHONE_SEPARATORS = Pattern.compile("[\\s.\\-]");
    private static final Pattern MULTI_SPACE = Pattern.compile("\\s+");

    /** Cột bảng `orders` → trường đơn chuẩn, cho {@code changed_fields} của order_updated. */
    private static final Map<String, String> CANONICAL_FIELD = Map.of(
            "receiver_name", "receiver.name", "receiver_phone", "receiver.phone",
            "receiver_address", "receiver.address_raw", "delivery_note", "delivery_note");

    private final ReferenceData refs;
    private final double timeScale;
    private final Clock clock;

    /**
     * @param timeScale hệ số nén thời gian của bộ sinh (TIME_SCALE), để tính deadline chặng SLA và thời hạn
     *                  giao của đơn S3 giống cách OMS / gateway tính
     */
    public OrderNormalizer(ReferenceData refs, double timeScale, Clock clock) {
        this.refs = refs;
        this.timeScale = timeScale;
        this.clock = clock;
    }

    /**
     * Bản ghi CDC của bảng `orders` (Debezium JSON, không kèm schema). INSERT / snapshot → order_created
     * (hoặc DLQ); UPDATE → order_cancelled khi status chuyển sang CANCELLED, còn lại order_updated.
     * Trả về null khi không có gì để phát (DELETE, UPDATE chỉ đổi updated_at).
     */
    public Normalized fromOmsCdc(JsonNode cdc, OrderRegistry registry) {
        String op = cdc.path("op").asText();
        String sourceRef = "oms.public.orders@lsn:" + cdc.path("source").path("lsn").asText();
        JsonNode after = cdc.path("after");
        return switch (op) {
            case "c", "r" -> normalize(Sources.omsRow(after, sourceRef, cdc), registry, () -> {
                throw new IllegalStateException("Đơn OMS đã có mã vận đơn");
            });
            case "u" -> omsUpdate(cdc.path("before"), after, sourceRef);
            default -> null;
        };
    }

    /** Bản ghi `partner.orders.raw` (đơn S2 gateway đã nhận và cấp mã). */
    public Normalized fromPartner(JsonNode envelope, OrderRegistry registry) {
        return normalize(Sources.partner(envelope), registry, () -> {
            throw new IllegalStateException("Đơn S2 đã có mã vận đơn");
        });
    }

    /**
     * Một dòng file S3. Dòng qua được DQ lấy mã từ {@code nextShipmentId} (dòng bị từ chối vì trùng thì mã đó
     * bỏ phí); dòng đã nhận ở lần chạy trước (cùng {@code source_ref} trong sổ) dùng lại mã cũ.
     */
    public Normalized fromBulkRow(BulkRow row, OrderRegistry registry, Supplier<String> nextShipmentId) {
        return normalize(Sources.bulkRow(row), registry, nextShipmentId);
    }

    Normalized normalize(SourceOrder s, OrderRegistry registry, Supplier<String> nextShipmentId) {
        Set<String> errors = new LinkedHashSet<>();
        List<String> warnings = new ArrayList<>();

        // ---- chuẩn hóa + DQ cứng
        Merchant merchant = s.merchantId() == null ? null : refs.merchants.get(s.merchantId());
        if (isBlank(s.merchantId())) {
            errors.add(MISSING_FIELD);
        } else if (merchant == null || !merchant.active()) {
            errors.add(UNKNOWN_MERCHANT);
        }
        String service = isBlank(s.service()) ? null : refs.services.get(AddressResolver.normalize(s.service()));
        if (isBlank(s.service())) {
            errors.add(MISSING_FIELD);
        } else if (service == null) {
            errors.add(UNKNOWN_SERVICE);
        }
        SourceParty rc = s.receiver(), sd = s.sender();
        if (isBlank(rc.name()) || isBlank(rc.phone()) || isBlank(rc.address()) || s.feePayer() == null
                || s.weightGram() == null) {
            errors.add(MISSING_FIELD);
        }
        String receiverPhone = phone(rc.phone()), senderPhone = phone(sd.phone());
        if ((!isBlank(rc.phone()) && receiverPhone == null) || (!isBlank(sd.phone()) && senderPhone == null)) {
            errors.add(INVALID_PHONE);
        } else if (receiverPhone != null && !receiverPhone.equals(rc.phone())) {
            warnings.add(PHONE_NORMALIZED);
        }
        if (s.weightGram() != null && s.weightGram() <= 0) {
            errors.add(NON_POSITIVE_WEIGHT);
        }
        long cod = s.codAmountVnd() == null ? 0 : s.codAmountVnd();
        if (cod < 0) {
            errors.add(NEGATIVE_COD);
        }
        AddressMatch to = rc.provinceId() != null ? structured(rc.provinceId(), rc.wardId())
                : refs.resolver.resolve(rc.province(), rc.district(), rc.ward(), rc.address());
        if (to.provinceId() == null) {
            errors.add(isBlank(rc.provinceId()) && isBlank(rc.province()) ? MISSING_FIELD : UNKNOWN_PROVINCE);
        } else if (to.wardId() == null) {
            warnings.add(WARD_UNRESOLVED);
        } else if (to.score() < AddressResolver.SCORE_EXACT) {
            warnings.add(ADDRESS_FUZZY_MATCH + "(score=" + to.score() + ")");
        }

        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), VN);
        if (!errors.isEmpty()) {
            return new Dlq(uuid("dlq|" + s.sourceRef()), now, s.sourceChannel(), s.sourceRef(), STAGE,
                    List.copyOf(errors), warnings, null, s.raw());
        }

        // ---- khử trùng: chỉ đơn đã qua DQ mới được ghi vào sổ
        String shipmentId = s.shipmentId() != null ? s.shipmentId() : nextShipmentId.get();
        Registered seen = s.merchantOrderRef() == null ? null : registry.claim(s.merchantId(),
                s.merchantOrderRef(), new Registered(shipmentId, s.sourceChannel(), s.sourceRef()));
        if (seen != null && seen.sourceRef().equals(s.sourceRef())) {
            shipmentId = seen.shipmentId();   // xử lý lại chính bản ghi này
        } else if (seen != null && !seen.shipmentId().equals(shipmentId)) {
            if (!SYSTEM_OF_RECORD.contains(s.sourceChannel())) {
                return new Dlq(uuid("dlq|" + s.sourceRef()), now, s.sourceChannel(), s.sourceRef(), STAGE,
                        List.of(CROSS_CHANNEL_DUPLICATE), warnings, seen.shipmentId(), s.raw());
            }
            // đơn OMS đã có mã vận đơn và sẽ có vòng đời: vẫn nhận, chỉ cảnh báo (sổ giữ đơn ghi trước)
            warnings.add(CROSS_CHANNEL_DUPLICATE + "(duplicate_of=" + seen.shipmentId() + ")");
        }

        // ---- làm giàu
        Party sender = new Party(
                clean(firstNonBlank(sd.name(), merchant.merchantName())),
                senderPhone != null ? senderPhone : phone(merchant.phone()),
                firstNonBlank(sd.provinceId(), merchant.pickupProvinceId()),
                firstNonBlank(sd.wardId(), merchant.pickupWardId()),
                clean(firstNonBlank(sd.address(), merchant.pickupAddress())), "2025", null, AddressResolver.SCORE_EXACT);
        Party receiver = new Party(clean(rc.name()), receiverPhone, to.provinceId(), to.wardId(), clean(rc.address()),
                to.scheme(), to.legacyWardId(), to.score());
        String zone = Pricing.zoneType(refs.wardOrProvince(sender.provinceId(), sender.wardId()),
                refs.wardOrProvince(receiver.provinceId(), receiver.wardId()));
        PricingRule rule = Pricing.findRule(refs.rules, service, zone, s.createdAt());
        long weight = s.weightGram();
        Quote expected = Pricing.quote(rule, zone, weight, s.lengthCm(), s.widthCm(), s.heightCm(),
                s.declaredValueVnd(), cod, merchant.discountPct());
        Fees quote = s.quote() != null ? s.quote() : new Fees(expected.pricingVersion(), expected.mainFeeVnd(),
                expected.fuelSurchargeVnd(), expected.remoteAreaFeeVnd(), expected.insuranceFeeVnd(),
                expected.codFeeVnd(), expected.discountVnd(), expected.totalFeeVnd());
        long delta = quote.totalFeeVnd() - expected.totalFeeVnd();
        boolean match = delta == 0 && quote.pricingVersion().equals(expected.pricingVersion());
        List<String> flags = match ? List.of() : List.of(FEE_MISMATCH);

        SlaConfig sla = refs.sla.get(ReferenceData.slaKey(service, zone));
        int legPickup = sla.pickupHours(), legOrigin = legPickup + sla.firstMileHours();
        SlaLegDeadlines legs = new SlaLegDeadlines(deadline(s.createdAt(), sla, legPickup),
                deadline(s.createdAt(), sla, legOrigin), deadline(s.createdAt(), sla, legOrigin + sla.linehaulHours()));
        OffsetDateTime promised = s.promisedDeliveryAt() != null ? s.promisedDeliveryAt()
                : deadline(s.createdAt(), sla, sla.totalHours());

        return new OrderCreated(
                uuid("order_created|" + s.sourceRef()), "order_created", s.createdAt(), now, SCHEMA_VERSION,
                shipmentId, s.sourceChannel(), s.sourceRef(), s.merchantId(), s.merchantOrderRef(), s.partnerId(),
                service, sender, receiver,
                firstNonBlank(s.pickupFacilityId(), merchant.defaultFacilityId()),
                s.deliveryFacilityId() != null ? s.deliveryFacilityId()
                        : receiver.wardId() == null ? null : refs.deliveryFacility.get(receiver.wardId()),
                new Parcel(s.itemCategory(), s.itemQuantity(), s.fragile(), weight, s.lengthCm(), s.widthCm(),
                        s.heightCm(), Pricing.volumetricWeight(rule, s.lengthCm(), s.widthCm(), s.heightCm()),
                        expected.chargedWeightGram()),
                s.declaredValueVnd() == null ? 0 : s.declaredValueVnd(), cod, s.feePayer(), zone, quote,
                new FeeCheck(expected.pricingVersion(), expected.totalFeeVnd(), delta, match ? "MATCH" : "MISMATCH"),
                promised, legs, flags, warnings);
    }

    private Normalized omsUpdate(JsonNode before, JsonNode after, String sourceRef) {
        String shipmentId = Sources.text(after, "shipment_id");
        String channel = Sources.text(after, "source_channel");
        OffsetDateTime eventTime = Sources.time(after.path("updated_at"));
        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), VN);
        if ("CANCELLED".equals(Sources.text(after, "status")) && !"CANCELLED".equals(Sources.text(before, "status"))) {
            return new OrderCancelled(uuid("order_cancelled|" + sourceRef), "order_cancelled", eventTime, now,
                    SCHEMA_VERSION, shipmentId, channel, sourceRef, Sources.text(after, "cancel_reason"));
        }
        Map<String, Change> changed = new LinkedHashMap<>();
        for (Iterator<Map.Entry<String, JsonNode>> it = after.fields(); it.hasNext(); ) {
            Map.Entry<String, JsonNode> f = it.next();
            JsonNode old = before.path(f.getKey());
            if (!f.getKey().equals("updated_at") && !old.isMissingNode() && !old.equals(f.getValue())) {
                Object oldValue = old, newValue = f.getValue();
                if (f.getKey().endsWith("_phone")) {   // SĐT ghi theo dạng chuẩn
                    oldValue = Objects.requireNonNullElse(phone(old.asText()), old);
                    newValue = Objects.requireNonNullElse(phone(f.getValue().asText()), f.getValue());
                }
                changed.put(CANONICAL_FIELD.getOrDefault(f.getKey(), f.getKey()), new Change(oldValue, newValue));
            }
        }
        return changed.isEmpty() ? null : new OrderUpdated(uuid("order_updated|" + sourceRef), "order_updated",
                eventTime, now, SCHEMA_VERSION, shipmentId, channel, sourceRef, changed);
    }

    /** Mốc tạo đơn + {@code hours} giờ, nén và áp giờ chốt đơn giống thời hạn giao. */
    private OffsetDateTime deadline(OffsetDateTime createdAt, SlaConfig sla, int hours) {
        SlaConfig leg = new SlaConfig(sla.serviceTypeId(), sla.zoneType(), hours, sla.pickupHours(),
                sla.firstMileHours(), sla.linehaulHours(), sla.lastMileHours(), sla.cutoffTime());
        return Pricing.promisedDeliveryAt(createdAt, leg, timeScale).withOffsetSameInstant(VN);
    }

    /** Xã có sẵn ID (OMS chọn từ danh mục): khớp chính xác theo địa giới mới. */
    private AddressMatch structured(String provinceId, String wardId) {
        if (!refs.remoteProvinces.containsKey(provinceId)) {
            return AddressMatch.UNKNOWN_PROVINCE;
        }
        boolean known = wardId != null && refs.wards.containsKey(wardId);
        return new AddressMatch(provinceId, known ? wardId : null, "2025", null, known ? AddressResolver.SCORE_EXACT : null);
    }

    /** SĐT dạng 0xxxxxxxxx, hoặc null nếu trống / sai. */
    static String phone(String raw) {
        if (isBlank(raw)) {
            return null;
        }
        Matcher m = PHONE.matcher(PHONE_SEPARATORS.matcher(raw).replaceAll(""));
        return m.matches() ? "0" + m.group(2) : null;
    }

    /** Tên, địa chỉ: Unicode NFC, bỏ khoảng trắng đầu / cuối, gộp nhiều khoảng trắng. */
    private static String clean(String text) {
        return MULTI_SPACE.matcher(Normalizer.normalize(text, Normalizer.Form.NFC).strip()).replaceAll(" ");
    }

    private static String uuid(String name) {
        return UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static String firstNonBlank(String a, String b) {
        return isBlank(a) ? b : a;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
