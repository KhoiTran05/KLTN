package kltn.normalize.address;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.Normalizer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;

/**
 * Chuẩn hóa địa chỉ (tỉnh, huyện, xã viết tự do, theo địa giới cũ hoặc mới) ra ID địa giới mới.
 *
 * <p>Phần tra (tỉnh, huyện, xã) chép từ `simulation/reference/address_lookup.py` (gateway dùng bản Python)
 * và được kiểm khớp từng ca với bản đó. Phần thêm của bản này:
 * <ul>
 *   <li>Cho biết địa chỉ viết theo địa giới cũ hay mới ({@code scheme}) và xã cũ khớp được.</li>
 *   <li>Cột xã trống thì tách tên xã từ địa chỉ tự do: thử từng đoạn ngăn bởi dấu phẩy, từ phải sang trái.</li>
 *   <li>Điểm tin cậy theo cách khớp: {@value #SCORE_EXACT} = đúng tên chính thức (có dấu);
 *       {@value #SCORE_ALIAS} = qua bí danh (viết tắt, bỏ dấu, tên ngắn);
 *       {@value #SCORE_FREE_TEXT} = tách từ địa chỉ tự do.</li>
 * </ul>
 *
 * <p>Dữ liệu: `ref_address_alias` và `ref_admin_unit_mapping` (S9, do dim_seeder sinh).
 */
public final class AddressResolver {

    public static final double SCORE_EXACT = 1.0;
    public static final double SCORE_ALIAS = 0.9;
    public static final double SCORE_FREE_TEXT = 0.8;

    private static final String[] WARD_PREFIXES = {"Phường ", "Xã ", "Thị trấn ", "Đặc khu "};

    /** level → bí danh → các target_id. */
    private final Map<String, Map<String, Set<String>>> alias = new HashMap<>();
    /** target_id (xã mới hoặc xã cũ) → khóa có dấu của tên chính thức, có và không có tiền tố loại. */
    private final Map<String, Set<String>> officialKeys = new HashMap<>();
    private final Map<String, String> newWardOf = new HashMap<>();
    private final Map<String, String> newProvinceOf = new HashMap<>();

    public AddressResolver(Iterable<CSVRecord> aliasRows, Iterable<CSVRecord> mappingRows) {
        for (CSVRecord r : aliasRows) {
            String level = r.get("level"), target = r.get("target_id");
            alias.computeIfAbsent(level, k -> new HashMap<>())
                    .computeIfAbsent(r.get("alias"), k -> new HashSet<>()).add(target);
            if (level.equals("WARD") || level.equals("WARD_LEGACY")) {
                officialKeys.computeIfAbsent(target, k -> officialNameKeys(r.get("target_name")));
            }
        }
        for (CSVRecord m : mappingRows) {
            newWardOf.put(m.get("old_ward_id"), m.get("new_ward_id"));
            newProvinceOf.put(m.get("old_province_id"), m.get("new_province_id"));
        }
    }

    /** Đọc từ thư mục chứa `ref_address_alias.csv`, `ref_admin_unit_mapping.csv` (vd `_dim_out/`). */
    public static AddressResolver fromDirectory(Path dir) throws IOException {
        try (Reader aliases = Files.newBufferedReader(dir.resolve("ref_address_alias.csv"), StandardCharsets.UTF_8);
             Reader mapping = Files.newBufferedReader(dir.resolve("ref_admin_unit_mapping.csv"), StandardCharsets.UTF_8)) {
            CSVFormat csv = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build();
            return new AddressResolver(csv.parse(aliases).getRecords(), csv.parse(mapping).getRecords());
        }
    }

    /**
     * Chuẩn hóa địa chỉ người nhận. {@code district} khác rỗng nghĩa là địa chỉ viết theo địa giới cũ.
     * {@code freeText} (địa chỉ đầy đủ / dòng địa chỉ) chỉ dùng khi cột xã trống.
     */
    public AddressMatch resolve(String province, String district, String ward, String freeText) {
        Set<String> provinces = new HashSet<>(ids("PROVINCE", province));
        for (String p : ids("PROVINCE_LEGACY", province)) {
            provinces.add(newProvinceOf.get(p));
        }
        if (provinces.isEmpty()) {
            return AddressMatch.UNKNOWN_PROVINCE;
        }
        // tên tỉnh cũ và mới trùng nhau luôn trỏ về cùng một tỉnh mới
        String provinceId = provinces.iterator().next();
        String scheme = isBlank(district) ? "2025" : "LEGACY";
        if (!isBlank(ward)) {
            AddressMatch m = matchWard(provinceId, province, district, ward, false);
            return m != null ? m : new AddressMatch(provinceId, null, scheme, null, null);
        }
        if (freeText != null) {
            String[] parts = freeText.split(",");
            for (int i = parts.length - 1; i >= 0; i--) {
                AddressMatch m = matchWard(provinceId, province, district, parts[i].trim(), true);
                if (m != null) {
                    return m;
                }
            }
        }
        return new AddressMatch(provinceId, null, scheme, null, null);
    }

    /** Một ứng viên xã duy nhất cho {@code ward} trong tỉnh đã tra, hoặc null. */
    private AddressMatch matchWard(String provinceId, String province, String district, String ward, boolean fromFreeText) {
        Predicate<String> inProvince = w -> w.startsWith(provinceId + "_");
        Set<String> districts = ids("DISTRICT_LEGACY", district);
        Predicate<String> inOldScope = old -> inProvince.test(newWardOf.get(old))
                && (districts.isEmpty() || districts.contains(old.substring(0, old.lastIndexOf("_W"))));

        Set<String> newWards = wardIds("WARD", ward, inProvince);
        Set<String> oldWards = wardIds("WARD_LEGACY", ward, inOldScope);
        // tên huyện có thể trùng giữa các tỉnh cũ đã nhập chung (Châu Thành ở Bến Tre, Trà Vinh → Vĩnh Long)
        Set<String> oldProvinces = ids("PROVINCE_LEGACY", province);
        Set<String> sameOldProvince = oldWards.stream()
                .filter(w -> oldProvinces.contains(w.split("_D")[0])).collect(Collectors.toSet());
        if (!sameOldProvince.isEmpty()) {
            oldWards = sameOldProvince;
        }
        Set<String> mapped = oldWards.stream().map(newWardOf::get).collect(Collectors.toSet());

        // có cấp huyện nghĩa là địa chỉ viết theo địa giới cũ → ưu tiên tra tên cũ
        boolean legacy = isBlank(district) ? newWards.isEmpty() : !mapped.isEmpty();
        Set<String> candidates = legacy ? mapped : newWards;
        if (candidates.size() != 1) {
            return null;
        }
        String wardId = candidates.iterator().next();
        String legacyWardId = null;
        if (legacy) {
            Set<String> olds = oldWards.stream().filter(w -> newWardOf.get(w).equals(wardId)).collect(Collectors.toSet());
            legacyWardId = olds.size() == 1 ? olds.iterator().next() : null;
        }
        String official = legacy ? legacyWardId : wardId;
        double score = fromFreeText ? SCORE_FREE_TEXT
                : official != null && officialKeys.getOrDefault(official, Set.of()).contains(accentedKey(ward))
                ? SCORE_EXACT : SCORE_ALIAS;
        // scheme theo cách viết: có cấp huyện là địa giới cũ, kể cả khi tên xã không đổi nên khớp qua tên mới
        String scheme = legacy || !isBlank(district) ? "LEGACY" : "2025";
        return new AddressMatch(provinceId, wardId, scheme, legacyWardId, score);
    }

    private Set<String> ids(String level, String text) {
        if (isBlank(text)) {
            return Set.of();
        }
        return alias.getOrDefault(level, Map.of()).getOrDefault(normalize(text), Set.of());
    }

    /** Xã thỏa `keep`: khớp đúng cả dấu thì lấy trước, không có mới khớp theo dạng bỏ dấu. */
    private Set<String> wardIds(String level, String text, Predicate<String> keep) {
        if (isBlank(text)) {
            return Set.of();
        }
        Map<String, Set<String>> byAlias = alias.getOrDefault(level, Map.of());
        Set<String> accented = byAlias.getOrDefault(accentedKey(text), Set.of()).stream()
                .filter(keep).collect(Collectors.toSet());
        if (!accented.isEmpty()) {
            return accented;
        }
        return byAlias.getOrDefault(normalize(text), Set.of()).stream().filter(keep).collect(Collectors.toSet());
    }

    private static Set<String> officialNameKeys(String name) {
        Set<String> keys = new HashSet<>();
        keys.add(accentedKey(name));
        for (String prefix : WARD_PREFIXES) {
            if (name.startsWith(prefix)) {
                keys.add(accentedKey(name.substring(prefix.length())));
            }
        }
        return keys;
    }

    /** Về dạng khóa của ref_address_alias: chữ thường, bỏ dấu, bỏ khoảng trắng và dấu câu. */
    public static String normalize(String text) {
        String nfd = Normalizer.normalize(text.toLowerCase(Locale.ROOT).replace('đ', 'd'), Normalizer.Form.NFD);
        StringBuilder out = new StringBuilder(nfd.length());
        for (char c : nfd.toCharArray()) {
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
                out.append(c);
            }
        }
        return out.toString();
    }

    /** Khóa còn dấu: giữ dấu cho các xã chỉ khác nhau ở dấu (Minh Quán / Minh Quân). */
    static String accentedKey(String text) {
        return Normalizer.normalize(text.toLowerCase(Locale.ROOT), Normalizer.Form.NFC).replaceAll("[^\\p{L}\\p{N}]", "");
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
