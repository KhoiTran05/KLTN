package kltn.normalize.pricing;

import java.time.OffsetDateTime;

/** Một dòng bảng giá (`pricing_rules` của OMS / `dim_pricing`). `effectiveTo` = null: còn hiệu lực. */
public record PricingRule(
        String pricingVersion,
        String serviceTypeId,
        String zoneType,
        int firstWeightGram,
        int firstWeightFee,
        int stepGram,
        int stepFee,
        int volumetricDivisor,
        double fuelSurchargePct,
        int remoteAreaFee,
        double insurancePct,
        long insuranceThreshold,
        double codFeePct,
        int codFeeMin,
        OffsetDateTime effectiveFrom,
        OffsetDateTime effectiveTo) {
}
