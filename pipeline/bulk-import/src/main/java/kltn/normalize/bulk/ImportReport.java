package kltn.normalize.bulk;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.io.Serializable;
import java.util.Comparator;
import java.util.List;
import kltn.normalize.order.Normalized;
import kltn.normalize.order.Normalized.Dlq;
import kltn.normalize.order.Normalized.OrderCreated;

/** Báo cáo import theo file, ghi lên S3 và trả cho shop (docs/data_samples.md §3.3). */
record ImportReport(String filePath, String merchantId, String importRunId, int totalRows, int accepted,
                    int rejected, int warnings, List<Row> rows) {

    static final String ACCEPTED = "ACCEPTED";
    static final String REJECTED = "REJECTED";

    /** Kết quả một dòng; trường rỗng không ghi ra. */
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    record Row(int rowNo, String status, String shipmentId, Long totalFeeVnd, List<String> errors,
               List<String> warnings, String duplicateOf) implements Serializable {

        static Row of(int rowNo, Normalized n) {
            if (n instanceof OrderCreated o) {
                return new Row(rowNo, ACCEPTED, o.shipmentId(), o.quote().totalFeeVnd(), List.of(),
                        List.copyOf(o.dqWarnings()), null);
            }
            Dlq d = (Dlq) n;
            return new Row(rowNo, REJECTED, null, null, List.copyOf(d.errors()), List.copyOf(d.dqWarnings()),
                    d.duplicateOf());
        }
    }

    /** {@code warnings} = số dòng có cảnh báo (nhận hay bị từ chối). */
    static ImportReport of(String filePath, String importRunId, List<Row> rows) {
        List<Row> sorted = rows.stream().sorted(Comparator.comparingInt(Row::rowNo)).toList();
        int accepted = (int) sorted.stream().filter(r -> r.status().equals(ACCEPTED)).count();
        int warnings = (int) sorted.stream().filter(r -> !r.warnings().isEmpty()).count();
        return new ImportReport(filePath, BulkFile.merchantId(filePath), importRunId, sorted.size(), accepted,
                sorted.size() - accepted, warnings, sorted);
    }
}
