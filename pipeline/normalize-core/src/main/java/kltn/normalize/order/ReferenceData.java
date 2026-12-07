package kltn.normalize.order;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import kltn.normalize.address.AddressResolver;
import kltn.normalize.pricing.PricingRule;
import kltn.normalize.pricing.SlaConfig;
import kltn.normalize.pricing.Ward;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;

/**
 * Dữ liệu tham chiếu của bước chuẩn hóa.
 *
 * <ul>
 *   <li>S9 (file CSV do dim_seeder sinh): dim_province, dim_ward, dim_service_type,
 *       ref_ward_delivery_facility, ref_address_alias, ref_admin_unit_mapping.</li>
 *   <li>OMS (bảng `merchants`, `pricing_rules`, `sla_config`): người gọi tự đọc (CDC hoặc JDBC) rồi truyền vào.
 *       {@code merchants} là Map nên có thể là Map được cập nhật liên tục.</li>
 * </ul>
 */
public final class ReferenceData {

    final AddressResolver resolver;
    final Map<String, Ward> wards;
    final Map<String, Boolean> remoteProvinces;
    final Map<String, String> deliveryFacility;
    /** khóa chuẩn hóa của service_type_id / service_code / service_name → service_type_id (chỉ dịch vụ có SLA). */
    final Map<String, String> services;
    final Map<String, Merchant> merchants;
    final List<PricingRule> rules;
    final Map<String, SlaConfig> sla = new HashMap<>();

    private ReferenceData(AddressResolver resolver, Map<String, Ward> wards, Map<String, Boolean> remoteProvinces,
                          Map<String, String> deliveryFacility, List<CSVRecord> serviceTypes,
                          Map<String, Merchant> merchants, List<PricingRule> rules, List<SlaConfig> slaConfig) {
        this.resolver = resolver;
        this.wards = wards;
        this.remoteProvinces = remoteProvinces;
        this.deliveryFacility = deliveryFacility;
        this.merchants = merchants;
        this.rules = rules;
        slaConfig.forEach(s -> sla.put(slaKey(s.serviceTypeId(), s.zoneType()), s));
        this.services = new HashMap<>();
        for (CSVRecord s : serviceTypes) {
            String id = s.get("service_type_id");
            if (slaConfig.stream().anyMatch(c -> c.serviceTypeId().equals(id))) {
                for (String name : List.of(id, s.get("service_code"), s.get("service_name"))) {
                    services.put(AddressResolver.normalize(name), id);
                }
            }
        }
        SERVICE_ALIASES.forEach((alias, id) -> {
            if (services.containsValue(id)) {
                services.putIfAbsent(alias, id);
            }
        });
    }

    /** Tên gọi tắt shop hay ghi trong file nhập (docs/data_samples.md §3.1: "Nhanh"). */
    private static final Map<String, String> SERVICE_ALIASES = Map.of("nhanh", "EXPRESS");

    /** Đọc bảng S9 từ thư mục CSV (vd `_dim_out/`), bảng OMS do người gọi truyền vào. */
    public static ReferenceData load(Path dimDir, Map<String, Merchant> merchants, List<PricingRule> rules,
                                     List<SlaConfig> slaConfig) throws IOException {
        Map<String, Ward> wards = new HashMap<>();
        read(dimDir, "dim_ward.csv", r -> wards.put(r.get("ward_id"),
                new Ward(r.get("province_id"), r.get("ward_type"), Boolean.parseBoolean(r.get("is_remote")))));
        Map<String, Boolean> remote = new HashMap<>();
        read(dimDir, "dim_province.csv", r -> remote.put(r.get("province_id"), Boolean.parseBoolean(r.get("is_remote"))));
        Map<String, String> delivery = new HashMap<>();
        read(dimDir, "ref_ward_delivery_facility.csv", r -> delivery.put(r.get("ward_id"), r.get("facility_id")));
        List<CSVRecord> serviceTypes = new ArrayList<>();
        read(dimDir, "dim_service_type.csv", serviceTypes::add);
        return new ReferenceData(AddressResolver.fromDirectory(dimDir), wards, remote, delivery, serviceTypes,
                merchants, rules, slaConfig);
    }

    /** Bảng S9 từ thư mục CSV, bảng OMS đọc một lần qua JDBC (app Kafka Streams, job import S3). */
    public static ReferenceData load(Path dimDir, Connection oms) throws IOException, SQLException {
        Map<String, Merchant> merchants = new HashMap<>();
        List<PricingRule> rules = new ArrayList<>();
        List<SlaConfig> sla = new ArrayList<>();
        try (Statement st = oms.createStatement()) {
            try (ResultSet r = st.executeQuery("""
                    SELECT merchant_id, merchant_name, phone, pickup_address, pickup_province_id, pickup_ward_id,
                           default_facility_id, discount_pct, status FROM merchants""")) {
                while (r.next()) {
                    merchants.put(r.getString(1), new Merchant(r.getString(1), r.getString(2), r.getString(3),
                            r.getString(4), r.getString(5), r.getString(6), r.getString(7), r.getDouble(8), r.getString(9)));
                }
            }
            try (ResultSet r = st.executeQuery("""
                    SELECT pricing_version, service_type_id, zone_type, first_weight_gram, first_weight_fee, step_gram,
                           step_fee, volumetric_divisor, fuel_surcharge_pct, remote_area_fee, insurance_pct,
                           insurance_threshold, cod_fee_pct, cod_fee_min, effective_from, effective_to
                    FROM pricing_rules ORDER BY effective_from""")) {
                while (r.next()) {
                    rules.add(new PricingRule(r.getString(1), r.getString(2), r.getString(3), r.getInt(4), r.getInt(5),
                            r.getInt(6), r.getInt(7), r.getInt(8), r.getDouble(9), r.getInt(10), r.getDouble(11),
                            r.getLong(12), r.getDouble(13), r.getInt(14), r.getObject(15, OffsetDateTime.class),
                            r.getObject(16, OffsetDateTime.class)));
                }
            }
            try (ResultSet r = st.executeQuery("""
                    SELECT service_type_id, zone_type, total_hours, pickup_hours, first_mile_hours, linehaul_hours,
                           last_mile_hours, cutoff_time FROM sla_config""")) {
                while (r.next()) {
                    sla.add(new SlaConfig(r.getString(1), r.getString(2), r.getInt(3), r.getInt(4), r.getInt(5),
                            r.getInt(6), r.getInt(7), r.getObject(8, LocalTime.class)));
                }
            }
        }
        return load(dimDir, merchants, rules, sla);
    }

    /** Thông tin xã để tính vùng giá; không có xã thì lùi về cấp tỉnh (giống gateway). */
    Ward wardOrProvince(String provinceId, String wardId) {
        Ward w = wardId == null ? null : wards.get(wardId);
        return w != null ? w : new Ward(provinceId, null, remoteProvinces.getOrDefault(provinceId, false));
    }

    static String slaKey(String serviceTypeId, String zoneType) {
        return serviceTypeId + "/" + zoneType;
    }

    private static void read(Path dir, String file, Consumer<CSVRecord> each) throws IOException {
        try (Reader in = Files.newBufferedReader(dir.resolve(file), StandardCharsets.UTF_8)) {
            CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build().parse(in).forEach(each);
        }
    }
}
