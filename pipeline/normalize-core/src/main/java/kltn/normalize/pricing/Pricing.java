package kltn.normalize.pricing;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * Báo giá: bản Java của `simulation/oms/pricing.py` (OMS, gateway và bộ sinh dùng bản Python).
 *
 * <p>Hai bản phải ra cùng kết quả đến từng đồng, nếu không bước kiểm tra cước sẽ gắn nhầm
 * FEE_MISMATCH. Kiểm bằng ca kiểm thử sinh từ bản Python (`python -m simulation.oms.export_pricing_cases`).
 * Hai chỗ dễ lệch:
 * <ul>
 *   <li>`round()` của Python làm tròn nửa về số chẵn → dùng {@link Math#rint}, không dùng `Math.round`.</li>
 *   <li>`timedelta / time_scale` làm tròn nửa về số chẵn ở mức micro giây, tính trên giá trị nhị phân
 *       chính xác của hệ số → chia bằng {@link BigDecimal}.</li>
 * </ul>
 */
public final class Pricing {

    private static final DateTimeFormatter YYMMDD = DateTimeFormatter.ofPattern("yyMMdd");
    private static final long MICROS_PER_HOUR = 3_600_000_000L;

    private Pricing() {
    }

    /**
     * Vùng giá theo địa giới mới. REMOTE: xã nhận là vùng xa (ưu tiên trên mọi vùng khác).
     * INNER_CITY: cùng tỉnh và cả hai đầu là phường.
     */
    public static String zoneType(Ward sender, Ward receiver) {
        if (receiver.remote()) {
            return "REMOTE";
        }
        if (!sender.provinceId().equals(receiver.provinceId())) {
            return "INTER_PROVINCE";
        }
        if ("PHUONG".equals(sender.wardType()) && "PHUONG".equals(receiver.wardType())) {
            return "INNER_CITY";
        }
        return "SAME_PROVINCE";
    }

    /** Quy tắc giá có hiệu lực tại `at`. */
    public static PricingRule findRule(List<PricingRule> rules, String serviceTypeId, String zone, OffsetDateTime at) {
        return rules.stream()
                .filter(r -> r.serviceTypeId().equals(serviceTypeId) && r.zoneType().equals(zone)
                        && !at.isBefore(r.effectiveFrom())
                        && (r.effectiveTo() == null || at.isBefore(r.effectiveTo())))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException(
                        "Không có bảng giá " + serviceTypeId + " / " + zone + " tại " + at));
    }

    /** Cân tính cước = max(cân thực, cân quy đổi = D×R×C / volumetric_divisor kg). Thiếu một chiều thì bỏ quy đổi. */
    public static long chargedWeight(PricingRule rule, long weightGram, Integer lengthCm, Integer widthCm, Integer heightCm) {
        Long volumetric = volumetricWeight(rule, lengthCm, widthCm, heightCm);
        return volumetric == null ? weightGram : Math.max(weightGram, volumetric);
    }

    /** Cân quy đổi (gram) = D×R×C / volumetric_divisor kg, làm tròn lên; null nếu thiếu một chiều. */
    public static Long volumetricWeight(PricingRule rule, Integer lengthCm, Integer widthCm, Integer heightCm) {
        if (missing(lengthCm) || missing(widthCm) || missing(heightCm)) {
            return null;
        }
        double cubic = (double) ((long) lengthCm * widthCm * heightCm * 1000);
        return (long) Math.ceil(cubic / rule.volumetricDivisor());
    }

    /** Báo giá một đơn. `declaredValueVnd` = null: không khai giá. */
    public static Quote quote(PricingRule rule, String zone, long weightGram, Integer lengthCm, Integer widthCm,
                              Integer heightCm, Long declaredValueVnd, long codAmountVnd, double discountPct) {
        long cw = chargedWeight(rule, weightGram, lengthCm, widthCm, heightCm);
        long steps = (long) Math.ceil((double) Math.max(0, cw - rule.firstWeightGram()) / rule.stepGram());
        long main = rule.firstWeightFee() + steps * rule.stepFee();
        long fuel = pyRound(main * rule.fuelSurchargePct());
        long remote = "REMOTE".equals(zone) ? rule.remoteAreaFee() : 0;
        long insurance = declaredValueVnd != null && declaredValueVnd > rule.insuranceThreshold()
                ? pyRound(declaredValueVnd * rule.insurancePct()) : 0;
        long codFee = codAmountVnd > 0 ? Math.max(pyRound(codAmountVnd * rule.codFeePct()), rule.codFeeMin()) : 0;
        long discount = pyRound(main * discountPct);
        return new Quote(rule.pricingVersion(), zone, cw, main, fuel, remote, insurance, codFee, discount,
                main + fuel + remote + insurance + codFee - discount);
    }

    /**
     * Thời hạn giao cam kết = mốc tính + total_hours, nén theo TIME_SCALE. Đơn tạo sau `cutoff_time` tính
     * từ 00:00 hôm sau, chỉ áp khi không nén (timeScale = 1).
     */
    public static OffsetDateTime promisedDeliveryAt(OffsetDateTime createdAt, SlaConfig sla, double timeScale) {
        OffsetDateTime start = createdAt;
        if (timeScale == 1 && createdAt.toLocalTime().isAfter(sla.cutoffTime())) {
            start = createdAt.toLocalDate().plusDays(1).atStartOfDay().atOffset(createdAt.getOffset());
        }
        long micros = BigDecimal.valueOf(sla.totalHours() * MICROS_PER_HOUR)
                .divide(new BigDecimal(timeScale), 0, RoundingMode.HALF_EVEN)
                .longValueExact();
        return start.plus(micros, ChronoUnit.MICROS);
    }

    /** Mã vận đơn VTP{yymmdd}{seq:08d}; `seq` lấy từ sequence `shipment_seq` của OMS. */
    public static String shipmentId(OffsetDateTime createdAt, long seq) {
        return String.format("VTP%s%08d", createdAt.format(YYMMDD), seq);
    }

    /** `round()` của Python với số thực: làm tròn nửa về số chẵn. */
    static long pyRound(double x) {
        return (long) Math.rint(x);
    }

    private static boolean missing(Integer cm) {
        return cm == null || cm == 0;
    }
}
