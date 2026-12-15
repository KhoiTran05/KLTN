package kltn.streaming;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import kltn.streaming.ShipmentMachine.Config;
import kltn.streaming.ShipmentMachine.Ev;
import kltn.streaming.ShipmentMachine.Order;
import kltn.streaming.ShipmentMachine.Result;
import kltn.streaming.ShipmentMachine.State;

/** Kịch bản theo các loại lỗi bộ sinh tiêm (data_samples.md §10), trên bảng ref_status_transition thật. */
class ShipmentMachineTest {

    static final long T0 = 1_800_000_000_000L;
    static final long H = 3_600_000 / 2000;           // một giờ mô phỏng = 1,8 s thật (TIME_SCALE 2000)
    static final long WM_DELAY = 60_000;
    static final String SID = "VTP26121400000001";
    static final String HUB_A = "HUB_P33_01";
    static final String HUB_B = "HUB_P15_01";
    static final String PO_A = "BC_P33_0001";
    static final String PO_B = "BC_P15_0001";

    final ShipmentMachine machine = ShipmentMachine.load(Path.of(System.getProperty("kltn.refDir")),
            new Config(WM_DELAY, 2, 4, 60_000, 600_000, 24 * H));

    /** EXPRESS liên tỉnh: lấy hàng 4h, rời hub gốc 14h, đến hub đích 44h, giao 62h (giờ mô phỏng). */
    static Ev order() {
        return new Ev("e01", "order_created", T0, 0, PO_A, null, 0, null,
                new Order("EXPRESS", "OMS_WEB", 100_000, T0 + 62 * H, T0 + 4 * H, T0 + 14 * H, T0 + 44 * H));
    }

    static Ev ev(String id, String type, double hours, String facility) {
        return ev(id, type, hours, facility, null, 0);
    }

    static Ev ev(String id, String type, double hours, String facility, String nextFacility, int attempt) {
        return new Ev(id, type, T0 + (long) (hours * H), 0, facility, nextFacility, attempt,
                type.equals("delivered") ? 100_000L : null, null);
    }

    /** Hành trình sạch, giao thành công lần đầu ở giờ 42. */
    static List<Ev> journey() {
        return new ArrayList<>(List.of(order(),
                ev("e02", "pickup_task_assigned", 0.1, PO_A),
                ev("e03", "picked_up", 2, PO_A),
                ev("e04", "arrived_at_origin_post_office", 3, PO_A),
                ev("e05", "departed_origin_post_office", 4, PO_A, HUB_A, 0),
                ev("e06", "arrived_at_hub", 5, HUB_A),
                ev("e07", "sorted_at_hub", 6, HUB_A, HUB_B, 0),
                ev("e08", "departed_hub", 7, HUB_A, HUB_B, 0),
                ev("e09", "arrived_at_hub", 30, HUB_B),
                ev("e10", "sorted_at_hub", 31, HUB_B, PO_B, 0),
                ev("e11", "departed_hub", 32, HUB_B, PO_B, 0),
                ev("e12", "arrived_at_destination_post_office", 35, PO_B),
                ev("e13", "dispatched_for_delivery", 40, PO_B, null, 1),
                ev("e14", "delivered", 42, PO_B, null, 1)));
    }

    static long at(double hours) {
        return T0 + (long) (hours * H);
    }

    static List<Map<String, Object>> rows(Result r, String table) {
        return r.out().stream().filter(o -> o.table().equals(table)).map(ShipmentMachine.Out::row).toList();
    }

    static Map<String, Object> lastState(Result r) {
        List<Map<String, Object>> s = rows(r, "shipment_state");
        return s.get(s.size() - 1);
    }

    static List<String> values(Result r, String table, String column) {
        return rows(r, table).stream().map(m -> String.valueOf(m.get(column))).toList();
    }

    static Map<String, Object> alert(Result r, String type) {
        return rows(r, "anomaly_alerts").stream().filter(m -> m.get("anomaly_type").equals(type)).findFirst()
                .orElse(null);
    }

    @Test
    void cleanJourneyIsDeliveredWithinSla() {
        State st = new State();
        Result r = machine.step(SID, st, journey(), at(43), 0);
        Map<String, Object> s = lastState(r);
        assertEquals("DELIVERED", s.get("status"));
        assertEquals("LAST_MILE", s.get("phase"));
        assertEquals("MET", s.get("sla_status"));
        assertEquals(1, s.get("sla_met"));
        assertEquals(1, s.get("first_attempt_success"));
        assertEquals(100_000L, s.get("cod_collected_vnd"));
        assertEquals(42 * H / 1000.0, (Double) s.get("e2e_transit_s"), 0.01);
        assertTrue(rows(r, "rejected_events").isEmpty());
        assertTrue(rows(r, "anomaly_alerts").isEmpty());
        assertEquals(at(43) + 600_000, r.nextCheckAt());   // giữ state thêm TOMBSTONE_TTL rồi xóa
        assertTrue(machine.step(SID, st, List.of(), at(43) + 600_000, 0).expired());
    }

    @Test
    void outOfOrderWithinWatermarkIsReordered() {
        State st = new State();
        List<Ev> all = journey();
        Ev pickedUp = all.remove(2);
        Result first = machine.step(SID, st, all.subList(0, 4), at(4.5), at(0));
        assertEquals("PICKUP_ASSIGNED", lastState(first).get("status"));   // e04, e05 chờ picked_up
        assertTrue(rows(first, "rejected_events").isEmpty());

        Result second = machine.step(SID, st, List.of(pickedUp), at(5), at(1));
        assertEquals("IN_TRANSIT", lastState(second).get("status"));
        assertTrue(rows(second, "rejected_events").isEmpty());
    }

    @Test
    void invalidTransitionIsReportedOnceWatermarkPasses() {
        State st = new State();
        List<Ev> events = journey().subList(0, 8);
        events.add(ev("bad", "arrived_at_destination_post_office", 6.5, PO_B));   // quét đến bưu cục đích khi còn SORTED
        Result before = machine.step(SID, st, events, at(8), 0);
        assertEquals("IN_TRANSIT", lastState(before).get("status"));   // các sự kiện thật vẫn áp bình thường
        assertTrue(rows(before, "rejected_events").isEmpty());
        assertTrue(rows(machine.step(SID, st, List.of(), at(9), at(6)), "rejected_events").isEmpty());

        Result after = machine.step(SID, st, List.of(), at(10), at(7));
        assertEquals(List.of("INVALID_TRANSITION"), values(after, "rejected_events", "reason"));
        assertEquals("bad", rows(after, "rejected_events").get(0).get("event_id"));
        assertEquals("SORTED", rows(after, "rejected_events").get(0).get("from_state"));
        assertTrue(rows(machine.step(SID, st, List.of(), at(11), at(8)), "rejected_events").isEmpty());
    }

    @Test
    void missingEventBlocksLaterOnesWithoutVerdictUntilItArrivesLate() {
        State st = new State();
        List<Ev> all = journey();
        Ev pickedUp = all.remove(2);
        Result first = machine.step(SID, st, all, at(42.5), 0);
        assertEquals("PICKUP_ASSIGNED", lastState(first).get("status"));
        // watermark đã qua mà vẫn chưa kết luận: không có sự kiện hợp lệ nào sau chúng
        assertTrue(rows(machine.step(SID, st, List.of(), at(43), at(42)), "rejected_events").isEmpty());

        Result second = machine.step(SID, st, List.of(pickedUp), at(44), at(42));
        assertEquals(List.of("LATE_EVENT"), values(second, "rejected_events", "reason"));
        assertEquals(ShipmentMachine.iso(at(42)), rows(second, "rejected_events").get(0).get("watermark"));
        assertEquals("DELIVERED", lastState(second).get("status"));   // trễ vẫn được áp
    }

    @Test
    void duplicateEventIdIsRejectedAndIgnored() {
        State st = new State();
        machine.step(SID, st, journey().subList(0, 3), at(2.5), 0);
        Result r = machine.step(SID, st, List.of(ev("e03", "picked_up", 2, PO_A)), at(3), 0);
        assertEquals(List.of("DUPLICATE_EVENT"), values(r, "rejected_events", "reason"));
        assertTrue(rows(r, "shipment_state").isEmpty());
    }

    @Test
    void eventsWithoutOrderRaiseOrphanAfterWait() {
        State st = new State();
        Ev scan = ev("o1", "arrived_at_origin_post_office", 0, PO_A);
        Result first = machine.step("VTP26121490000001", st, List.of(scan), T0, 0);
        assertTrue(first.out().isEmpty());
        assertEquals(T0 + 60_000, first.nextCheckAt());

        Result timeout = machine.step("VTP26121490000001", st, List.of(), T0 + 60_000, 0);
        assertEquals(List.of("ORPHAN_EVENT"), values(timeout, "anomaly_alerts", "anomaly_type"));
        assertEquals("o1", rows(timeout, "anomaly_alerts").get(0).get("record_ref"));
        assertTrue(machine.step("VTP26121490000001", st, List.of(), T0 + 70_000, 0).out().isEmpty());
    }

    @Test
    void eventsBeforeOrderAreHeldUntilOrderArrives() {
        State st = new State();
        List<Ev> all = journey();
        machine.step(SID, st, all.subList(1, 3), at(2), 0);
        Result r = machine.step(SID, st, List.of(all.get(0)), at(2) + 5_000, 0);
        assertEquals("PICKED_UP", lastState(r).get("status"));
        assertNull(alert(machine.step(SID, st, List.of(), at(2) + 60_000, 0), "ORPHAN_EVENT"));
    }

    @Test
    void noEventAfterScanGoesStuckThenLost() {
        State st = new State();
        machine.step(SID, st, journey().subList(0, 4), at(3), 0);   // AT_ORIGIN_PO, chặng đầu 10h
        long stuckAt = at(3) + 2 * 10 * H + WM_DELAY;   // 2 × chặng + độ trễ watermark cho phép
        assertNull(alert(machine.step(SID, st, List.of(), stuckAt - 1, 0), "STUCK"));

        Result stuck = machine.step(SID, st, List.of(), stuckAt, 0);
        assertEquals("e04", alert(stuck, "STUCK").get("record_ref"));   // record_ref = lần quét cuối, như nhãn STUCK
        assertEquals("STUCK", lastState(stuck).get("health"));

        Result lost = machine.step(SID, st, List.of(), at(3) + 4 * 10 * H + WM_DELAY, 0);
        assertEquals("CRITICAL", alert(lost, "LOST").get("severity"));
        assertNull(alert(lost, "STUCK"));   // mỗi cảnh báo chỉ ghi một lần
        assertEquals("LOST", lastState(lost).get("health"));
        assertFalse(lost.expired());
        assertTrue(machine.step(SID, st, List.of(), at(3) + 600_000, 0).expired());
    }

    @Test
    void stuckThresholdFollowsLatestEventWhenEarlierOneIsLate() {
        State st = new State();
        List<Ev> events = journey().subList(0, 8);
        events.remove(6);   // sorted_at_hub đến trễ: trạng thái kẹt ở AT_HUB, sự kiện mới nhất là departed_hub (7h)
        machine.step(SID, st, events, at(7), 0);
        // chờ theo chặng trung chuyển (30h), không theo chặng đầu (10h) của AT_HUB
        assertNull(alert(machine.step(SID, st, List.of(), at(7 + 2 * 10) + WM_DELAY + 1, 0), "STUCK"));
        assertEquals("e08", alert(machine.step(SID, st, List.of(), at(7 + 2 * 30) + WM_DELAY, 0), "STUCK")
                .get("record_ref"));
    }

    @Test
    void hubOtherThanNextFacilityIsAbnormalRoute() {
        List<Ev> events = journey();
        events.add(ev("wrong", "arrived_at_hub", 20, "HUB_P48_01"));
        events.add(ev("w2", "sorted_at_hub", 21, "HUB_P48_01", HUB_B, 0));
        events.add(ev("w3", "departed_hub", 22, "HUB_P48_01", HUB_B, 0));
        Result r = machine.step(SID, new State(), events, at(43), 0);
        assertEquals(List.of("ABNORMAL_ROUTE"), values(r, "anomaly_alerts", "anomaly_type"));
        assertEquals("wrong", rows(r, "anomaly_alerts").get(0).get("record_ref"));
        assertEquals(ShipmentMachine.iso(at(43)), rows(r, "anomaly_alerts").get(0).get("detected_at"));   // giờ xử lý
        assertEquals("DELIVERED", lastState(r).get("status"));
        assertTrue(rows(r, "rejected_events").isEmpty());
    }

    @Test
    void lateFirstHubArrivalIsNotAbnormalRoute() {
        State st = new State();
        List<Ev> events = journey().subList(0, 9);
        events.remove(5);   // lần đến hub gốc đến trễ: sorted_at_hub, departed_hub (next = HUB_B) đã nhận, chưa áp được
        assertNull(alert(machine.step(SID, st, events, at(30), 0), "ABNORMAL_ROUTE"));
        assertNull(alert(machine.step(SID, st, List.of(journey().get(5)), at(31), 0), "ABNORMAL_ROUTE"));
    }

    @Test
    void wrongHubDoesNotCompleteDestinationHubLeg() {
        State st = new State();
        List<Ev> events = journey().subList(0, 8);
        events.add(ev("wrong", "arrived_at_hub", 20, "HUB_P48_01"));
        machine.step(SID, st, events, at(21), 0);
        Result r = machine.step(SID, st, List.of(), at(44) + 1, 0);   // quá arrive_dest_hub_by, hàng còn ở hub sai
        assertTrue(((String) alert(r, "SLA_AT_RISK").get("detail")).startsWith("Quá arrive_dest_hub_by"));
    }

    @Test
    void missedLegDeadlineIsAtRiskAndLateDeliveryBreaches() {
        State st = new State();
        Result atRisk = machine.step(SID, st, journey().subList(0, 2), at(4) + 1, 0);   // quá pickup_by
        assertEquals("AT_RISK", lastState(atRisk).get("sla_status"));
        assertEquals(List.of("SLA_AT_RISK"), values(atRisk, "anomaly_alerts", "anomaly_type"));
        Result twoLegs = machine.step(SID, st, List.of(), at(14) + 1, 0);   // quá thêm depart_origin_hub_by
        assertTrue(((String) alert(twoLegs, "SLA_AT_RISK").get("detail")).startsWith("Quá depart_origin_hub_by"));

        List<Ev> late = journey();
        late.set(13, ev("e14", "delivered", 70, PO_B, null, 1));
        Map<String, Object> s = lastState(machine.step(SID, new State(), late, at(71), 0));
        assertEquals("BREACHED", s.get("sla_status"));
        assertEquals(0, s.get("sla_met"));
    }

    @Test
    void twoFailuresThenReturn() {
        List<Ev> events = journey().subList(0, 13);
        events.addAll(List.of(
                ev("f1", "failed_delivery", 41, PO_B, null, 1),
                ev("d2", "dispatched_for_delivery", 65, PO_B, null, 2),
                ev("f2", "failed_delivery", 66, PO_B, null, 2),
                ev("ri", "return_initiated", 70, PO_B),
                ev("rt", "returned_to_sender", 120, PO_A)));
        Result r = machine.step(SID, new State(), events, at(121), 0);
        assertEquals(List.of("MULTIPLE_FAILURES"), values(r, "anomaly_alerts", "anomaly_type"));
        Map<String, Object> s = lastState(r);
        assertEquals("RETURNED", s.get("status"));
        assertEquals("RETURN", s.get("phase"));
        assertEquals(2, s.get("attempt_count"));
        assertEquals(0, s.get("first_attempt_success"));
        assertEquals(1, s.get("is_redelivery"));
        assertNull(s.get("sla_met"));
    }
}
