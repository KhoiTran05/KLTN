package kltn.normalize.pricing;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.io.InputStream;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * So bản Java với bản Python trên `pricing_cases.json`
 * (sinh bởi `python -m simulation.oms.export_pricing_cases`): mọi ca phải ra đúng kết quả của pricing.py.
 */
class PricingTest {

    private static final ObjectMapper JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            // giữ nguyên offset +07:00: giờ chốt đơn so theo giờ địa phương
            .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE);

    private static JsonNode cases;
    private static List<PricingRule> rules;
    private static final Map<String, SlaConfig> SLA = new HashMap<>();

    @BeforeAll
    static void load() throws IOException {
        try (InputStream in = PricingTest.class.getResourceAsStream("/pricing_cases.json")) {
            cases = JSON.readTree(in);
        }
        rules = List.of(JSON.treeToValue(cases.get("rules"), PricingRule[].class));
        for (SlaConfig s : JSON.treeToValue(cases.get("sla"), SlaConfig[].class)) {
            SLA.put(s.serviceTypeId() + "/" + s.zoneType(), s);
        }
    }

    @Test
    void zoneType() {
        assertAll(each("zone_cases", c -> () -> assertEquals(
                c.get("expected").asText(), Pricing.zoneType(ward(c.get("sender")), ward(c.get("receiver"))),
                c.toString())));
    }

    @Test
    void findRule() {
        assertAll(each("find_rule_cases", c -> () -> assertEquals(
                c.get("expected_version").asText(),
                Pricing.findRule(rules, c.get("service_type_id").asText(), c.get("zone_type").asText(),
                        time(c.get("at"))).pricingVersion(),
                c.toString())));
    }

    @Test
    void quote() {
        assertAll(each("quote_cases", c -> () -> {
            String zone = c.get("zone_type").asText();
            PricingRule rule = Pricing.findRule(rules, c.get("service_type_id").asText(), zone, time(c.get("at")));
            Quote got = Pricing.quote(rule, zone, c.get("weight_gram").asLong(),
                    intOrNull(c.get("length_cm")), intOrNull(c.get("width_cm")), intOrNull(c.get("height_cm")),
                    c.get("declared_value_vnd").isNull() ? null : c.get("declared_value_vnd").asLong(),
                    c.get("cod_amount_vnd").asLong(), c.get("discount_pct").asDouble());
            assertEquals(JSON.treeToValue(c.get("expected"), Quote.class), got, c.toString());
        }));
    }

    @Test
    void promisedDeliveryAt() {
        assertAll(each("promised_cases", c -> () -> assertEquals(
                time(c.get("expected")),
                Pricing.promisedDeliveryAt(time(c.get("created_at")),
                        SLA.get(c.get("service_type_id").asText() + "/" + c.get("zone_type").asText()),
                        c.get("time_scale").asDouble()),
                c.toString())));
    }

    @Test
    void shipmentId() {
        assertAll(each("shipment_id_cases", c -> () -> assertEquals(
                c.get("expected").asText(), Pricing.shipmentId(time(c.get("created_at")), c.get("seq").asLong()))));
    }

    /** Một phép kiểm cho mỗi ca trong mục `name`; assertAll báo hết các ca sai chứ không dừng ở ca đầu. */
    private static Stream<Executable> each(String name, Function<JsonNode, Executable> check) {
        return StreamSupport.stream(cases.get(name).spliterator(), false).map(check);
    }

    private static OffsetDateTime time(JsonNode n) {
        return OffsetDateTime.parse(n.asText());
    }

    private static Integer intOrNull(JsonNode n) {
        return n.isNull() ? null : n.asInt();
    }

    private static Ward ward(JsonNode n) {
        return new Ward(n.get("province_id").asText(),
                n.get("ward_type").isNull() ? null : n.get("ward_type").asText(), n.get("is_remote").asBoolean());
    }
}
