package kltn.normalize.order;

/** Các cột của bảng OMS `merchants` mà bước chuẩn hóa cần (đọc được thẳng từ `after` của bản ghi CDC). */
public record Merchant(
        String merchantId,
        String merchantName,
        String phone,
        String pickupAddress,
        String pickupProvinceId,
        String pickupWardId,
        String defaultFacilityId,
        double discountPct,
        String status) {

    public boolean active() {
        return "ACTIVE".equals(status);
    }
}
