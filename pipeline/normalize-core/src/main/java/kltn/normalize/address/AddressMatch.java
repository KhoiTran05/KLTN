package kltn.normalize.address;

/**
 * Kết quả chuẩn hóa một địa chỉ (các trường `receiver.*` của đơn chuẩn).
 *
 * @param provinceId  tỉnh theo địa giới mới; null = không tra được tỉnh (UNKNOWN_PROVINCE)
 * @param wardId      xã theo địa giới mới; null = không xác định được xã (WARD_UNRESOLVED)
 * @param scheme      "LEGACY" nếu địa chỉ viết theo địa giới cũ (có cấp huyện, hoặc xã khớp qua tên cũ),
 *                    "2025" nếu theo địa giới mới
 * @param legacyWardId xã cũ khớp được qua tên cũ; null nếu xã khớp qua tên mới
 * @param score       mức tin cậy theo cách khớp xã (xem {@link AddressResolver}); null khi không ra xã
 */
public record AddressMatch(String provinceId, String wardId, String scheme, String legacyWardId, Double score) {

    public static final AddressMatch UNKNOWN_PROVINCE = new AddressMatch(null, null, null, null, null);
}
