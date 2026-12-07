package kltn.normalize.address;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Ca kiểm thử `address_cases.json` sinh bởi `python -m simulation.reference.export_address_cases`: địa chỉ
 * người nhận của bộ sinh (S2, S3) kèm đáp án đúng và kết quả của bản Python.
 */
class AddressResolverTest {

    private static AddressResolver resolver;
    private static List<JsonNode> cases;

    @BeforeAll
    static void load() throws IOException {
        resolver = AddressResolver.fromDirectory(Path.of(System.getProperty("kltn.refDir")));
        try (InputStream in = AddressResolverTest.class.getResourceAsStream("/address_cases.json")) {
            cases = StreamSupport.stream(new ObjectMapper().readTree(in).spliterator(), false).toList();
        }
    }

    /** Không dùng địa chỉ tự do thì bản Java phải ra đúng như AddressLookup bản Python. */
    @Test
    void sameAsPythonWithoutFreeText() {
        assertAll(cases.stream().map(c -> (Executable) () -> {
            AddressMatch m = resolver.resolve(text(c, "province"), text(c, "district"), text(c, "ward"), null);
            assertEquals(text(c, "python_province_id"), m.provinceId(), c.toString());
            assertEquals(text(c, "python_ward_id"), m.wardId(), c.toString());
        }));
    }

    /** Ca nào bản Python ra đúng thì bản Java (có dùng địa chỉ tự do) cũng phải ra đúng. */
    @Test
    void noRegressionAgainstPython() {
        assertAll(cases.stream()
                .filter(c -> text(c, "expected_ward_id").equals(text(c, "python_ward_id")))
                .map(c -> (Executable) () -> assertEquals(text(c, "expected_ward_id"), resolve(c).wardId(), c.toString())));
    }

    /** Bảng độ chính xác so với đáp án của bộ sinh (in ra khi chạy test). */
    @Test
    void accuracyReport() {
        Map<String, int[]> byGroup = new TreeMap<>();   // đúng, sai, không ra xã, đúng scheme
        Map<String, int[]> byScore = new TreeMap<>();
        List<String> wrong = new ArrayList<>();
        List<String> unresolved = new ArrayList<>();
        for (JsonNode c : cases) {
            AddressMatch m = resolve(c);
            String expected = text(c, "expected_ward_id");
            int outcome = m.wardId() == null ? 2 : m.wardId().equals(expected) ? 0 : 1;
            int[] g = byGroup.computeIfAbsent(text(c, "source") + " / " + text(c, "scheme") + " / " + text(c, "noise"),
                    k -> new int[4]);
            g[outcome]++;
            g[3] += text(c, "scheme").equals(m.scheme()) ? 1 : 0;
            byScore.computeIfAbsent(m.score() == null ? "null" : m.score().toString(), k -> new int[3])[outcome]++;
            (outcome == 1 ? wrong : outcome == 2 ? unresolved : new ArrayList<String>()).add(c + " -> " + m);
        }
        int[] total = new int[4];
        StringBuilder out = new StringBuilder("\nĐộ chính xác chuẩn hóa địa chỉ (nguồn / dạng địa chỉ / nhiễu)\n");
        out.append(String.format("%-40s %6s %6s %6s %8s %8s%n", "nhóm", "đúng", "sai", "không ra", "chính xác", "scheme"));
        byGroup.forEach((k, g) -> {
            int n = g[0] + g[1] + g[2];
            out.append(String.format("%-40s %6d %6d %6d %8.1f%% %7.1f%%%n", k, g[0], g[1], g[2], 100.0 * g[0] / n, 100.0 * g[3] / n));
            for (int i = 0; i < 4; i++) {
                total[i] += g[i];
            }
        });
        int n = total[0] + total[1] + total[2];
        out.append(String.format("%-40s %6d %6d %6d %8.1f%% %7.1f%%%n", "TỔNG", total[0], total[1], total[2],
                100.0 * total[0] / n, 100.0 * total[3] / n));
        out.append("\nTheo điểm khớp (đúng / sai / không ra)\n");
        byScore.forEach((k, g) -> out.append(String.format("  score %-5s %6d %6d %6d%n", k, g[0], g[1], g[2])));
        out.append("\nCa ra sai xã:\n");
        wrong.forEach(w -> out.append("  ").append(w).append('\n'));
        out.append("\nCa không ra xã:\n");
        unresolved.forEach(w -> out.append("  ").append(w).append('\n'));
        System.out.println(out);
    }

    /** Ví dụ địa chỉ cũ trong docs/data_samples.md §4: P. Nam Dương (cũ) thuộc Phường Hải Châu (mới). */
    @Test
    void legacyExampleFromDocs() {
        AddressMatch m = resolver.resolve("Đà Nẵng", "Hải Châu", "Nam Dương",
                "15 Nguyễn Văn Linh, P. Nam Dương, Q. Hải Châu, Đà Nẵng");
        assertEquals("P48", m.provinceId());
        assertEquals("P48_W20242", m.wardId());
        assertEquals("LEGACY", m.scheme());
        assertEquals("P48_D492_W20242", m.legacyWardId());
    }

    @Test
    void scoreByMatchKind() {
        assertEquals(AddressResolver.SCORE_EXACT, resolver.resolve("TP.HCM", null, "Phường Sài Gòn", null).score());
        assertEquals(AddressResolver.SCORE_EXACT, resolver.resolve("TP.HCM", null, "Sài Gòn", null).score());
        assertEquals(AddressResolver.SCORE_ALIAS, resolver.resolve("TP.HCM", null, "P.Sai Gon", null).score());
        AddressMatch fromText = resolver.resolve("TP.HCM", null, "", "102 Nguyễn Huệ, Phường Sài Gòn");
        assertEquals("P79_W26740", fromText.wardId());
        assertEquals(AddressResolver.SCORE_FREE_TEXT, fromText.score());
    }

    @Test
    void unresolved() {
        assertEquals(AddressMatch.UNKNOWN_PROVINCE, resolver.resolve("Không Có Tỉnh Này", null, "Phường 1", null));
        AddressMatch noWard = resolver.resolve("Đà Nẵng", "Hòa Vang", "", "Thôn Đông");
        assertEquals("P48", noWard.provinceId());
        assertNull(noWard.wardId());
        assertNull(noWard.score());
        assertEquals("LEGACY", noWard.scheme());
    }

    private static AddressMatch resolve(JsonNode c) {
        return resolver.resolve(text(c, "province"), text(c, "district"), text(c, "ward"), text(c, "free_text"));
    }

    private static String text(JsonNode c, String field) {
        JsonNode v = c.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }
}
