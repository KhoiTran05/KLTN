package kltn.normalize.order;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

/**
 * Đầu ra của bước chuẩn hóa (docs/data_samples.md §4): ba loại sự kiện đơn chuẩn đi vào
 * `logistics.orders.canonical`, bản ghi lỗi đi vào `logistics.orders.dlq`.
 */
public sealed interface Normalized {

    /** Khóa Kafka: mã vận đơn; bản ghi DLQ chưa chắc có mã nên dùng {@code source_ref}. */
    @JsonIgnore
    String key();

    record OrderCreated(
            String eventId,
            String eventType,
            OffsetDateTime eventTime,
            OffsetDateTime processingTime,
            String schemaVersion,
            String shipmentId,
            String sourceChannel,
            String sourceRef,
            String merchantId,
            String merchantOrderRef,
            String partnerId,
            String serviceTypeId,
            Party sender,
            Party receiver,
            String pickupFacilityId,
            String deliveryFacilityId,
            Parcel parcel,
            long declaredValueVnd,
            long codAmountVnd,
            String feePayer,
            String zoneType,
            Fees quote,
            FeeCheck feeCheck,
            OffsetDateTime promisedDeliveryAt,
            SlaLegDeadlines slaLegDeadlines,
            List<String> dqFlags,
            List<String> dqWarnings) implements Normalized {

        @Override
        public String key() {
            return shipmentId;
        }
    }

    /** Cập nhật đơn trên OMS: {@code changed_fields} = trường đơn chuẩn → {old, new}. */
    record OrderUpdated(
            String eventId,
            String eventType,
            OffsetDateTime eventTime,
            OffsetDateTime processingTime,
            String schemaVersion,
            String shipmentId,
            String sourceChannel,
            String sourceRef,
            Map<String, Change> changedFields) implements Normalized {

        @Override
        public String key() {
            return shipmentId;
        }
    }

    record OrderCancelled(
            String eventId,
            String eventType,
            OffsetDateTime eventTime,
            OffsetDateTime processingTime,
            String schemaVersion,
            String shipmentId,
            String sourceChannel,
            String sourceRef,
            String cancelReason) implements Normalized {

        @Override
        public String key() {
            return shipmentId;
        }
    }

    /**
     * Bản ghi bị từ chối. {@code dq_warnings} giữ cả cảnh báo mềm đã tìm thấy;
     * {@code duplicate_of} = mã vận đơn của đơn gốc khi lỗi là CROSS_CHANNEL_DUPLICATE.
     */
    record Dlq(
            String dlqId,
            OffsetDateTime failedAt,
            String sourceChannel,
            String sourceRef,
            String stage,
            List<String> errors,
            List<String> dqWarnings,
            String duplicateOf,
            JsonNode raw) implements Normalized {

        @Override
        public String key() {
            return sourceRef;
        }
    }

    record Party(
            String name,
            String phone,
            String provinceId,
            String wardId,
            String addressRaw,
            String addressScheme,
            String legacyWardId,
            Double addressMatchScore) {
    }

    record Parcel(
            String itemCategory,
            Integer itemQuantity,
            boolean isFragile,
            long weightGram,
            Integer lengthCm,
            Integer widthCm,
            Integer heightCm,
            Long volumetricWeightGram,
            long chargedWeightGram) {
    }

    /** Báo giá của kênh nguồn (OMS / gateway); nguồn không gửi báo giá thì là báo giá do bước chuẩn hóa tính. */
    record Fees(
            String pricingVersion,
            long mainFeeVnd,
            long fuelSurchargeVnd,
            long remoteAreaFeeVnd,
            long insuranceFeeVnd,
            long codFeeVnd,
            long discountVnd,
            long totalFeeVnd) {
    }

    /** So báo giá của nguồn với báo giá tính lại; không ghi lý do lệch. */
    record FeeCheck(
            String expectedPricingVersion,
            long expectedTotalFeeVnd,
            long deltaVnd,
            String status) {
    }

    record SlaLegDeadlines(
            OffsetDateTime pickupBy,
            OffsetDateTime departOriginHubBy,
            OffsetDateTime arriveDestHubBy) {
    }

    @JsonPropertyOrder({"old", "new"})   // Jackson 2.15 đưa trường đổi tên lên trước
    record Change(Object old, @JsonProperty("new") Object newValue) {
    }
}
