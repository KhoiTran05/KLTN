package kltn.streaming;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * State machine theo vận đơn, Java thuần để test không cần Spark:
 * <ul>
 *   <li>Chuyển trạng thái theo bảng {@code ref_status_transition}.</li>
 *   <li>State giữ mọi sự kiện đã nhận; mỗi lần có sự kiện mới thì áp lại từ đầu theo thứ tự event_time, nên sự kiện
 *   đến sai thứ tự (kể cả sự kiện đến trước {@code order_created}) vẫn ra đúng trạng thái.</li>
 *   <li>Sự kiện không áp được chỉ bị kết luận {@code INVALID_TRANSITION} khi watermark đã qua nó (sự kiện trước nó
 *   không còn tới nữa) và đã có sự kiện hợp lệ sau nó. Thiếu một sự kiện ở giữa (đến trễ) thì mọi sự kiện sau cùng
 *   không áp được, chưa kết luận, chờ sự kiện thiếu tới.</li>
 *   <li>Khử trùng {@code event_id} trong state ({@code DUPLICATE_EVENT}); sự kiện có event_time nhỏ hơn watermark
 *   ghi {@code LATE_EVENT} nhưng vẫn áp vào trạng thái.</li>
 *   <li>Ngưỡng STUCK / LOST theo chặng của trạng thái hiện tại, độ dài chặng lấy từ deadline SLA của đơn (đã nén
 *   TIME_SCALE). Quá deadline một chặng → {@code SLA_AT_RISK}; chờ mãi không có đơn → {@code ORPHAN_EVENT}.</li>
 * </ul>
 * Mọi mốc thời gian là epoch ms; {@code now} là giờ xử lý, cùng thang với event_time vì bộ sinh phát theo giờ thật.
 */
final class ShipmentMachine implements Serializable {

    /** Một sự kiện, chỉ các trường state machine cần; {@code order} khác null với order_created. */
    record Ev(String id, String type, long time, int seq, String facility, String routeId, int attempt,
              Long codCollected, Order order) implements Serializable {}

    /** Trường của order_created; deadline đã nén theo TIME_SCALE. */
    record Order(String serviceTypeId, String sourceChannel, long codAmount, long promisedAt, long pickupBy,
                 long departOriginHubBy, long arriveDestHubBy) implements Serializable {}

    /** Một dòng ghi ClickHouse: bảng + cột → giá trị (thời gian dạng chuỗi ISO 8601). */
    record Out(String table, Map<String, Object> row) {}

    /** Kết quả một lần gọi: dòng ghi ra, state có bị xóa không, lần kiểm tra kế tiếp (giờ xử lý). */
    record Result(List<Out> out, boolean expired, long nextCheckAt) {}

    /** State của một vận đơn giữa các micro-batch (public: Encoders.javaSerialization yêu cầu). */
    public static final class State implements Serializable {
        final List<Ev> events = new ArrayList<>();      // mọi sự kiện khác event_id đã nhận, theo thứ tự ORDER
        final Set<String> seen = new HashSet<>();        // event_id đã nhận
        final Set<String> reported = new HashSet<>();    // cảnh báo / sự kiện bị loại đã ghi, không ghi lại
        long firstArrival;
        long lastArrival;
        String lastRow = "";                             // tóm tắt dòng shipment_state đã ghi gần nhất
    }

    /** Ngưỡng và hằng số; thời lượng tính bằng ms thật. */
    record Config(long watermarkDelayMs, double stuckFactor, double lostFactor, long orphanWaitMs, long ttlMs,
                  long redeliveryMs) implements Serializable {}

    static final Comparator<Ev> ORDER = Comparator.comparingLong(Ev::time)
            .thenComparing(e -> !e.type().equals("order_created"))
            .thenComparingInt(Ev::seq);

    private static final Set<String> TERMINAL = Set.of("DELIVERED", "RETURNED", "CANCELLED");

    private final Map<String, String[]> transitions;   // "from|event_type" → {to_state, phase}; from "*" = mọi trạng thái
    private final Map<String, String[]> routeHubs;     // route_id → {origin_hub_id, destination_hub_id}
    private final Map<String, String> statusAfter = new HashMap<>();   // event_type → trạng thái sau sự kiện đó
    private final Config cfg;

    ShipmentMachine(Map<String, String[]> transitions, Map<String, String[]> routeHubs, Config cfg) {
        this.transitions = transitions;
        this.routeHubs = routeHubs;
        this.cfg = cfg;
        transitions.forEach((key, to) -> {
            if (!to[0].equals("*")) {
                statusAfter.put(key.substring(key.indexOf('|') + 1), to[0]);
            }
        });
    }

    /** Đọc {@code ref_status_transition.csv} và {@code dim_route.csv} (S9, không có ô chứa dấu phẩy). */
    static ShipmentMachine load(Path refDir, Config cfg) {
        Map<String, String[]> transitions = new HashMap<>();
        for (String[] c : csv(refDir.resolve("ref_status_transition.csv"))) {   // from_state,event_type,to_state,phase
            transitions.put(c[0] + "|" + c[1], new String[] {c[2], c[3]});
        }
        Map<String, String[]> routes = new HashMap<>();
        for (String[] c : csv(refDir.resolve("dim_route.csv"))) {   // route_id,route_name,origin_hub_id,destination_hub_id,…
            routes.put(c[0], new String[] {c[2], c[3]});
        }
        return new ShipmentMachine(transitions, routes, cfg);
    }

    private static List<String[]> csv(Path file) {
        try {
            return Files.readAllLines(file).stream().skip(1).filter(l -> !l.isBlank())
                    .map(l -> l.split(",", -1)).toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Các event_type có trong bảng chuyển trạng thái: chỉ những sự kiện này vào state machine. */
    Set<String> eventTypes() {
        Set<String> types = new HashSet<>();
        transitions.keySet().forEach(k -> types.add(k.substring(k.indexOf('|') + 1)));
        return types;
    }

    /** Áp {@code incoming} (rỗng khi hết thời gian chờ) vào {@code st}; {@code wm} = watermark hiện tại. */
    Result step(String sid, State st, List<Ev> incoming, long now, long wm) {
        List<Out> out = new ArrayList<>();
        for (Ev e : incoming) {
            if (!st.seen.add(e.id())) {
                out.add(rejected("DUPLICATE_EVENT", sid, e, now, null, null));
                continue;
            }
            if (e.time() < wm) {
                out.add(rejected("LATE_EVENT", sid, e, now, null, wm));
            }
            st.events.add(e);
            if (st.firstArrival == 0) {
                st.firstArrival = now;
            }
            st.lastArrival = now;
        }
        st.events.sort(ORDER);

        Replay r = replay(sid, st.events, now);
        for (Map.Entry<String, Out> a : r.alerts.entrySet()) {
            if (st.reported.add(a.getKey())) {
                out.add(a.getValue());
            }
        }
        Ev latest = st.events.get(st.events.size() - 1);
        Order o = r.order;
        boolean terminal = TERMINAL.contains(r.status);
        long next = Long.MAX_VALUE;

        String health = "OK";
        String slaStatus = "";
        if (o != null && !terminal) {
            // Chặng theo sự kiện mới nhất đã nhận, không theo trạng thái đã áp: khi một sự kiện trước đó đến trễ,
            // trạng thái còn kẹt ở chặng cũ (ngắn hơn) và sẽ báo STUCK nhầm. Cộng thêm độ trễ watermark: sự kiện kế
            // tiếp được phép đến trễ chừng đó, chưa phải dấu hiệu mất tín hiệu.
            long leg = legMs(statusAfter.getOrDefault(latest.type(), r.status), o, r.createdAt);
            long stuckAt = latest.time() + (long) (cfg.stuckFactor() * leg) + cfg.watermarkDelayMs();
            long lostAt = latest.time() + (long) (cfg.lostFactor() * leg) + cfg.watermarkDelayMs();
            if (now >= lostAt) {
                health = "LOST";
            } else if (now >= stuckAt) {
                health = "STUCK";
                next = lostAt;
            } else {
                next = stuckAt;
            }
            if (!health.equals("OK")) {
                alert(st, out, "STUCK", sid, now, r.facility, "WARNING", latest,
                        "Không có sự kiện sau " + latest.type() + " (trạng thái " + r.status + ")");
            }
            if (health.equals("LOST")) {
                alert(st, out, "LOST", sid, now, r.facility, "CRITICAL", latest,
                        "Nghi thất lạc: không có sự kiện sau " + latest.type() + " (trạng thái " + r.status + ")");
            }
            slaStatus = "ON_TRACK";
            String[] legNames = {"pickup_by", "depart_origin_hub_by", "arrive_dest_hub_by", "promised_delivery_at"};
            long[] deadlines = {o.pickupBy(), o.departOriginHubBy(), o.arriveDestHubBy(), o.promisedAt()};
            boolean[] done = {r.legPickup, r.legOrigin, r.legDestHub, false};
            for (int i = 0; i < 4; i++) {
                if (done[i]) {
                    continue;
                }
                if (now > deadlines[i]) {
                    slaStatus = "AT_RISK";
                    alert(st, out, "SLA_AT_RISK|" + legNames[i], "SLA_AT_RISK", sid, now, r.facility, "WARNING", latest,
                            "Quá " + legNames[i] + " " + iso(deadlines[i]) + " (trạng thái " + r.status + ")");
                } else {
                    next = Math.min(next, deadlines[i] + 1);
                }
            }
        } else if (terminal && r.status.equals("DELIVERED")) {
            slaStatus = r.completedAt <= o.promisedAt() ? "MET" : "BREACHED";
        }

        if (o == null && now - st.firstArrival >= cfg.orphanWaitMs()) {
            Ev first = st.events.get(0);
            alert(st, out, "ORPHAN_EVENT", sid, now, first.facility(), "WARNING", first,
                    "Chưa có order_created sau " + (now - st.firstArrival) / 1000 + " s, "
                    + st.events.size() + " sự kiện đang chờ");
        } else if (o == null) {
            next = Math.min(next, st.firstArrival + cfg.orphanWaitMs());
        }

        boolean closing = terminal || health.equals("LOST") || o == null;
        long expireAt = closing ? st.lastArrival + cfg.ttlMs() : Long.MAX_VALUE;
        boolean expired = now >= expireAt;
        next = Math.min(next, expireAt);

        // Sự kiện không áp được: kết luận khi watermark đã qua nó và có sự kiện hợp lệ sau nó, hoặc khi xóa state
        long lastApplied = r.lastApplied == null ? Long.MIN_VALUE : r.lastApplied.time();
        for (Unfit u : r.unfit) {
            if (o == null || st.reported.contains("INVALID|" + u.e.id())) {
                continue;
            }
            if (expired || (wm > u.e.time() && lastApplied > u.e.time())) {
                st.reported.add("INVALID|" + u.e.id());
                out.add(rejected("INVALID_TRANSITION", sid, u.e, now, u.from, null));
            } else {
                next = Math.min(next, Math.max(now + 1000, u.e.time() + cfg.watermarkDelayMs() + 1000));
            }
        }

        String summary = r.status + "|" + health + "|" + slaStatus + "|" + st.events.size();
        if (o != null && !summary.equals(st.lastRow)) {
            st.lastRow = summary;
            out.add(stateRow(sid, r, latest, health, slaStatus, now));
        }
        return new Result(out, expired, next);
    }

    /** Độ dài chặng (ms thật) mà trạng thái hiện tại đang chờ hoàn thành, để đặt ngưỡng STUCK / LOST. */
    private long legMs(String status, Order o, long createdAt) {
        return switch (status) {
            case "CREATED", "PICKUP_ASSIGNED" -> o.pickupBy() - createdAt;
            case "PICKED_UP", "AT_ORIGIN_PO", "AT_HUB", "SORTED" -> o.departOriginHubBy() - o.pickupBy();
            case "IN_TRANSIT" -> o.arriveDestHubBy() - o.departOriginHubBy();
            case "AT_DEST_PO", "OUT_FOR_DELIVERY" -> o.promisedAt() - o.arriveDestHubBy();
            case "DELIVERY_FAILED" -> cfg.redeliveryMs();   // giao lại sau khoảng một ngày
            default -> o.promisedAt() - createdAt;          // RETURNING: hàng hoàn đi lại cả hành trình
        };
    }

    private record Unfit(Ev e, String from) {}

    /** Trạng thái tính lại từ đầu trên danh sách sự kiện đã sắp xếp. */
    private static final class Replay {
        Order order;
        long createdAt;
        String status = "";
        String phase = "";
        String facility = "";
        String route;          // route_id của tuyến (từ lần rời bưu cục gốc / đến hub)
        String firstHub;
        String hub;
        Long hubArrivedAt;
        Long pickedUpAt;
        Long originPoArrivedAt;
        Long originPoDepartedAt;
        Long lastDispatchAt;
        long completedAt;
        long hubDwellMs;
        int attempts;
        int failures;
        Long codCollected;
        boolean legPickup;
        boolean legOrigin;
        boolean legDestHub;
        Ev lastApplied;
        final List<Unfit> unfit = new ArrayList<>();
        final Map<String, Out> alerts = new LinkedHashMap<>();
    }

    /** {@code now}: detected_at của cảnh báo (giờ xử lý, như mọi cảnh báo khác, để đo độ trễ phát hiện). */
    private Replay replay(String sid, List<Ev> events, long now) {
        Replay r = new Replay();
        for (Ev e : events) {
            String[] to = r.status.isEmpty() ? transitions.get("|" + e.type())
                    : transitions.getOrDefault(r.status + "|" + e.type(), transitions.get("*|" + e.type()));
            if (to == null) {
                r.unfit.add(new Unfit(e, r.status));
                continue;
            }
            if (!to[0].equals("*")) {
                r.status = to[0];
            }
            if (!to[1].equals("ANY")) {
                r.phase = to[1];
            }
            r.lastApplied = e;
            if (e.facility() != null) {
                r.facility = e.facility();
            }
            switch (e.type()) {
                case "order_created" -> {
                    r.order = e.order();
                    r.createdAt = e.time();
                }
                case "picked_up" -> {
                    r.pickedUpAt = e.time();
                    r.legPickup = true;
                }
                case "arrived_at_origin_post_office" -> r.originPoArrivedAt = e.time();
                case "departed_origin_post_office" -> {
                    r.originPoDepartedAt = e.time();
                    r.route = e.routeId();
                }
                case "arrived_at_hub" -> arrivedAtHub(sid, r, e, now);
                case "departed_hub" -> {
                    if (r.hubArrivedAt != null) {
                        long dwell = e.time() - r.hubArrivedAt;
                        r.hubDwellMs += dwell;
                        long limit = r.order == null ? Long.MAX_VALUE : r.order.departOriginHubBy() - r.order.pickupBy();
                        if (dwell > limit) {
                            r.alerts.put("LONG_HUB_DWELL|" + e.id(), anomaly("LONG_HUB_DWELL", sid, now, r.hub,
                                    "WARNING", e, "Nằm hub " + dwell / 1000 + " s > " + limit / 1000 + " s (cả chặng đầu)"));
                        }
                        r.hubArrivedAt = null;
                    }
                    r.legOrigin = true;
                }
                case "arrived_at_destination_post_office" -> {
                    r.legOrigin = true;
                    r.legDestHub = true;
                }
                case "dispatched_for_delivery" -> {
                    r.lastDispatchAt = e.time();
                    r.attempts = Math.max(r.attempts, e.attempt());
                }
                case "failed_delivery" -> {
                    r.attempts = Math.max(r.attempts, e.attempt());
                    if (++r.failures == 2) {
                        r.alerts.put("MULTIPLE_FAILURES|" + e.id(), anomaly("MULTIPLE_FAILURES", sid, now,
                                e.facility(), "WARNING", e, "Giao thất bại lần 2"));
                    }
                }
                case "delivered" -> {
                    r.attempts = Math.max(r.attempts, e.attempt());
                    r.codCollected = e.codCollected();
                    r.completedAt = e.time();
                }
                case "returned_to_sender", "order_cancelled" -> r.completedAt = e.time();
                default -> { }
            }
        }
        return r;
    }

    /** Đến hub: hub ∉ {hub gốc, hub đích} của tuyến → ABNORMAL_ROUTE (tuyến null hoặc lạ thì bỏ qua). */
    private void arrivedAtHub(String sid, Replay r, Ev e, long now) {
        r.hub = e.facility();
        r.hubArrivedAt = e.time();
        if (e.routeId() != null) {
            r.route = e.routeId();
        }
        String[] hubs = r.route == null ? null : routeHubs.get(r.route);
        if (e.routeId() != null && hubs != null && !e.facility().equals(hubs[0]) && !e.facility().equals(hubs[1])) {
            r.alerts.put("ABNORMAL_ROUTE|" + e.id(), anomaly("ABNORMAL_ROUTE", sid, now, e.facility(), "WARNING", e,
                    "Đến " + e.facility() + ", tuyến " + r.route + " đi " + hubs[0] + " → " + hubs[1]));
        }
        if (r.firstHub == null) {
            r.firstHub = e.facility();
        } else if (hubs != null ? e.facility().equals(hubs[1]) : !e.facility().equals(r.firstHub)) {
            r.legDestHub = true;
        }
    }

    private void alert(State st, List<Out> out, String type, String sid, long now, String facility, String severity,
                       Ev ref, String detail) {
        alert(st, out, type + "|" + ref.id(), type, sid, now, facility, severity, ref, detail);
    }

    /** Ghi cảnh báo nếu {@code key} chưa ghi lần nào cho vận đơn này. */
    private void alert(State st, List<Out> out, String key, String type, String sid, long now, String facility,
                       String severity, Ev ref, String detail) {
        if (st.reported.add(key)) {
            out.add(anomaly(type, sid, now, facility, severity, ref, detail));
        }
    }

    private static Out anomaly(String type, String sid, long at, String facility, String severity, Ev ref, String detail) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("detected_at", iso(at));
        row.put("shipment_id", sid);
        row.put("facility_id", facility);
        row.put("anomaly_type", type);
        row.put("severity", severity);
        row.put("detail", detail);
        row.put("record_ref", ref.id());
        return new Out("anomaly_alerts", row);
    }

    private static Out rejected(String reason, String sid, Ev e, long now, String fromState, Long wm) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("detected_at", iso(now));
        row.put("reason", reason);
        row.put("event_id", e.id());
        row.put("shipment_id", sid);
        row.put("event_type", e.type());
        row.put("event_time", iso(e.time()));
        row.put("processing_time", iso(now));
        row.put("facility_id", e.facility());
        row.put("from_state", fromState);
        row.put("watermark", wm == null ? null : iso(wm));
        return new Out("rejected_events", row);
    }

    private static Out stateRow(String sid, Replay r, Ev latest, String health, String slaStatus, long now) {
        Order o = r.order;
        boolean delivered = r.status.equals("DELIVERED");
        boolean finished = delivered || r.status.equals("RETURNED");
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("shipment_id", sid);
        row.put("status", r.status);
        row.put("phase", r.phase);
        row.put("health", health);
        row.put("sla_status", slaStatus);
        row.put("current_facility_id", r.facility);
        row.put("service_type_id", o.serviceTypeId());
        row.put("source_channel", o.sourceChannel());
        row.put("created_at", iso(r.createdAt));
        row.put("promised_delivery_at", iso(o.promisedAt()));
        row.put("completed_at", TERMINAL.contains(r.status) ? iso(r.completedAt) : null);
        row.put("e2e_transit_s", finished ? seconds(r.completedAt, r.createdAt) : null);
        row.put("pickup_lead_s", seconds(r.pickedUpAt, r.createdAt));
        row.put("first_mile_s", seconds(r.originPoArrivedAt, r.pickedUpAt));
        row.put("origin_po_dwell_s", seconds(r.originPoDepartedAt, r.originPoArrivedAt));
        row.put("total_hub_dwell_s", r.hubDwellMs / 1000.0);
        row.put("last_mile_s", delivered ? seconds(r.completedAt, r.lastDispatchAt) : null);
        row.put("sla_met", delivered ? (r.completedAt <= o.promisedAt() ? 1 : 0) : null);
        row.put("attempt_count", r.attempts);
        row.put("first_attempt_success", finished ? (delivered && r.attempts <= 1 ? 1 : 0) : null);
        row.put("is_redelivery", finished ? (r.attempts > 1 ? 1 : 0) : null);
        row.put("cod_amount_vnd", o.codAmount());
        row.put("cod_collected_vnd", r.codCollected);
        row.put("last_event_type", latest.type());
        row.put("last_event_time", iso(latest.time()));
        row.put("updated_at", iso(now));
        return new Out("shipment_state", row);
    }

    private static Double seconds(Long end, Long start) {
        return end == null || start == null ? null : (end - start) / 1000.0;
    }

    static String iso(long ms) {
        return Instant.ofEpochMilli(ms).toString();
    }
}
