package kltn.normalize.pricing;

import java.time.LocalTime;

/** Một dòng `sla_config`: thời hạn giao theo dịch vụ × vùng, chia 4 chặng; total = tổng 4 chặng. */
public record SlaConfig(
        String serviceTypeId,
        String zoneType,
        int totalHours,
        int pickupHours,
        int firstMileHours,
        int linehaulHours,
        int lastMileHours,
        LocalTime cutoffTime) {
}
