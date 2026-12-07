package kltn.normalize.pricing;

/** Kết quả báo giá; tên trường trùng các cột báo giá của bảng `orders` và `quote.*` của đơn chuẩn. */
public record Quote(
        String pricingVersion,
        String zoneType,
        long chargedWeightGram,
        long mainFeeVnd,
        long fuelSurchargeVnd,
        long remoteAreaFeeVnd,
        long insuranceFeeVnd,
        long codFeeVnd,
        long discountVnd,
        long totalFeeVnd) {
}
