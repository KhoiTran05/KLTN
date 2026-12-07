package kltn.normalize.order;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import kltn.normalize.order.Normalized.Fees;

/**
 * Đơn sau bước map theo kênh, trước chuẩn hóa: cùng một dạng cho mọi nguồn nhưng giá trị còn
 * nguyên như nguồn gửi (SĐT, địa chỉ, tên dịch vụ chưa chuẩn hóa). Trường số null = trống hoặc
 * không đọc được. Trường chỉ có ở một số kênh để null ở kênh còn lại.
 *
 * @param shipmentId  null với dòng S3 (cấp khi dòng được nhận)
 * @param quote       báo giá của nguồn; null với S3 (bước chuẩn hóa tự báo giá)
 * @param pickupFacilityId, deliveryFacilityId  chỉ OMS có sẵn
 */
record SourceOrder(
        String sourceChannel,
        String sourceRef,
        String partnerId,
        String shipmentId,
        String merchantId,
        String merchantOrderRef,
        String service,
        OffsetDateTime createdAt,
        SourceParty sender,
        SourceParty receiver,
        String itemCategory,
        Integer itemQuantity,
        boolean fragile,
        Long weightGram,
        Integer lengthCm,
        Integer widthCm,
        Integer heightCm,
        Long declaredValueVnd,
        Long codAmountVnd,
        String feePayer,
        String pickupFacilityId,
        String deliveryFacilityId,
        Fees quote,
        OffsetDateTime promisedDeliveryAt,
        JsonNode raw) {

    /**
     * Người gửi / nhận. OMS có sẵn {@code provinceId} / {@code wardId}; S2 / S3 chỉ có tên tỉnh / huyện / xã
     * viết tự do. Trường trống của người gửi lấy theo hồ sơ merchant.
     */
    record SourceParty(String name, String phone, String address, String provinceId, String wardId,
                       String province, String district, String ward) {
    }
}
