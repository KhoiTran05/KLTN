package kltn.normalize.pricing;

/**
 * Thông tin xã cần cho vùng giá (cột của `dim_ward`). Không tra được xã thì dùng thông tin cấp tỉnh:
 * `wardType` = null, `remote` = `dim_province.is_remote`.
 */
public record Ward(String provinceId, String wardType, boolean remote) {
}
