"""Vòng đời vận đơn S4 / S5 / S7 cho một đơn S1 / S2 (docs/data_samples.md §5–§8).

Thời lượng từng chặng lấy theo `sla_config`
(lấy hàng, chặng đầu, trung chuyển, chặng cuối) với biến thiên ngẫu nhiên, nên phần lớn đơn đạt SLA
còn một phần trễ, nhất là đơn phải giao lại.
"""
from __future__ import annotations

import itertools
import random
import uuid
from datetime import datetime, timedelta

from simulation.oms import pricing

SCHEMA_VERSION = "v2.0"
TOPIC_TRACKING = "logistics.tracking.events"
TOPIC_SHIPPER = "logistics.shipper.events"
TOPIC_FINANCIAL = "logistics.financial.events"

_DELIVERY_FAILURES = {
    "RECEIVER_ABSENT": "Người nhận vắng nhà", "PHONE_NOT_ANSWERED": "Gọi 3 lần không nghe máy",
    "WRONG_ADDRESS": "Sai số nhà", "RECEIVER_REFUSED": "Người nhận từ chối nhận hàng",
    "OUTSIDE_DELIVERY_HOURS": "Hẹn giao ngoài giờ",
}
_PICKUP_FAILURES = ["SENDER_ABSENT", "GOODS_NOT_READY"]
_RELATIONS = ["SELF", "SELF", "SELF", "FAMILY", "NEIGHBOR", "SECURITY", "RECEPTION"]
_tx_seq = itertools.count(1)


def _uuid() -> str:
    return str(uuid.uuid4())


def transaction_id(at: datetime) -> str:
    return f"TX-{at:%Y%m%d}-{next(_tx_seq):09d}"


def _staff(rnd: random.Random, facility: dict) -> str:
    return f"STF_{facility['province_id']}_{rnd.randint(1, 3000):04d}"


def plan_lifecycle(refs, rnd: random.Random, spec: dict, t0: float, scale: float, faults) -> dict:
    """Mọi sự kiện vận hành / tài chính của một vận đơn, thời điểm đã quy ra giây thật.

    `spec`: shipment_id, merchant, sender_ward, receiver_ward, pickup_facility, delivery_facility,
    service_type_id, zone, weight, dims, declared, cod, fee_payer, quote (báo giá lúc tạo đơn).
    Trả về {"events": [(emit_wall, topic, key, envelope)], "delivered": ... | None, "finished": ... | None}.
    """
    sid, m = spec["shipment_id"], spec["merchant"]
    created = datetime.fromtimestamp(t0, refs.tz)
    sla = refs.sla[(spec["service_type_id"], spec["zone"])]
    pickup_fac, delivery_fac = refs.facilities[spec["pickup_facility"]], refs.facilities[spec["delivery_facility"]]
    o_hub, d_hub, route_id = refs.pick_hubs(pickup_fac["province_id"], delivery_fac["province_id"])
    pickup_shipper = refs.pick_shipper(pickup_fac["facility_id"])
    delivery_shipper = refs.pick_shipper(delivery_fac["facility_id"])
    H = 3600.0
    events: list[dict] = []   # {"t": giây mô phỏng, "topic", "key", "env"}
    seq = itertools.count(1)

    def at(t):
        return created + timedelta(seconds=t / scale)

    def add(t, topic, key, etype, source, fields, device=None):
        env = {"event_id": _uuid(), "event_type": etype, "event_time": at(t).isoformat(), "processing_time": None,
               "schema_version": SCHEMA_VERSION, "shipment_id": sid, "source_system": source}
        if device:
            env["device_id"] = device
        env.update(fields)
        events.append({"t": t, "topic": topic, "key": key, "env": env})
        return env

    def scan(t, fac, etype, extra=None, device=None, staff=None):
        return add(t, TOPIC_TRACKING, fac["facility_id"], etype, "PDA", {
            "facility_id": fac["facility_id"], "facility_type": fac["facility_type"], "sequence_no": next(seq),
            "scanned_by": staff or _staff(rnd, fac), **(extra or {})},
            device or f"PDA-{fac['facility_id']}-{rnd.randint(1, 20):02d}")

    def app(t, shipper, fac, etype, extra, ward=None):
        lat, lon = (ward["latitude"] + rnd.uniform(-0.01, 0.01), ward["longitude"] + rnd.uniform(-0.01, 0.01)) \
            if ward else (None, None)
        return add(t, TOPIC_SHIPPER, shipper, etype, "SHIPPER_APP", {
            "shipper_id": shipper, "facility_id": fac["facility_id"], "gps_lat": lat, "gps_lon": lon, **extra},
            f"APP-{shipper}")

    def finance(t, etype, extra):
        return add(t, TOPIC_FINANCIAL, m["merchant_id"], etype, "FINANCE", {
            "transaction_id": transaction_id(at(t)), "merchant_id": m["merchant_id"],
            "facility_id": pickup_fac["facility_id"], "branch_id": pickup_fac["branch_id"],
            "service_type_id": spec["service_type_id"], **extra})

    # ---- Lấy hàng (S5) + chốt cước (S7)
    task_id = f"PU-{created:%Y%m%d}-{pickup_fac['facility_id'][-4:]}-{rnd.randint(1, 9999):04d}"
    t = rnd.uniform(1, 10) * 60
    app(t, pickup_shipper, pickup_fac, "pickup_task_assigned",
        {"task_id": task_id, "due_by": at(sla["pickup_hours"] * H).isoformat()})
    if rnd.random() < 0.05:
        t = rnd.uniform(0.2, 0.6) * sla["pickup_hours"] * H
        app(t, pickup_shipper, pickup_fac, "pickup_failed", {
            "task_id": task_id, "failure_reason_code": rnd.choice(_PICKUP_FAILURES),
            "reschedule_at": at(t + 0.5 * sla["pickup_hours"] * H).isoformat()}, spec["sender_ward"])
        t += rnd.uniform(0.5, 1.0) * sla["pickup_hours"] * H
    else:
        t = rnd.uniform(0.2, 1.05) * sla["pickup_hours"] * H
    weight, dims = spec["weight"], spec["dims"]
    actual = weight if rnd.random() < 0.85 else weight + rnd.choice([100, 300, 500, 900, 1500])
    app(t, pickup_shipper, pickup_fac, "picked_up", {
        "task_id": task_id, "actual_weight_gram": actual, "actual_length_cm": dims[0], "actual_width_cm": dims[1],
        "actual_height_cm": dims[2], "parcel_count": 1, "photo_ref": f"s3://pod/pickup/{sid}.jpg"}, spec["sender_ward"])

    rule = pricing.find_rule(refs.rules, spec["service_type_id"], spec["zone"], created)
    final = pricing.quote(rule, spec["zone"], actual, *dims, spec["declared"], spec["cod"], m["discount_pct"])
    quoted = spec["quote"]
    fee_fields = {k: final[k] for k in ("main_fee_vnd", "fuel_surcharge_vnd", "remote_area_fee_vnd",
                                        "insurance_fee_vnd", "cod_fee_vnd", "discount_vnd")}
    t_fee = t + rnd.uniform(10, 60)
    if final["total_fee_vnd"] == quoted["total_fee_vnd"]:
        finance(t_fee, "fee_confirmed", {"pricing_version": final["pricing_version"], **fee_fields,
                                         "total_fee_vnd": final["total_fee_vnd"]})
    else:   # cân lại khác cân khai báo, hoặc báo giá lúc tạo đơn bị sai
        finance(t_fee, "fee_adjusted", {
            "pricing_version": final["pricing_version"], "reason_code": "REWEIGH",
            "old_charged_weight_gram": quoted["charged_weight_gram"], "new_charged_weight_gram": final["charged_weight_gram"],
            **fee_fields, "old_total_fee_vnd": quoted["total_fee_vnd"], "new_total_fee_vnd": final["total_fee_vnd"],
            "adjustment_vnd": final["total_fee_vnd"] - quoted["total_fee_vnd"]})

    # ---- Chặng đầu: bưu cục gốc → hub gốc (S4)
    fm, lh, lm = sla["first_mile_hours"] * H, sla["linehaul_hours"] * H, sla["last_mile_hours"] * H
    t += rnd.uniform(0.1, 0.25) * fm
    scan(t, pickup_fac, "arrived_at_origin_post_office", {"scan_weight_gram": actual})
    t += rnd.uniform(0.1, 0.2) * fm
    scan(t, pickup_fac, "departed_origin_post_office", {"route_id": route_id, "next_facility_id": o_hub["facility_id"]})
    t += rnd.uniform(0.1, 0.2) * fm
    scan(t, o_hub, "arrived_at_hub", {"route_id": route_id, "prev_facility_id": pickup_fac["facility_id"]})
    same_hub = o_hub["facility_id"] == d_hub["facility_id"]
    next_from_origin = (delivery_fac if same_hub else d_hub)["facility_id"]

    def sort_and_depart(t, hub, nxt, route, misscan=False):
        sorter = f"SORTER-{hub['facility_id']}-{rnd.choice('ABC')}"
        t += rnd.uniform(0.1, 0.25) * fm
        scan(t, hub, "sorted_at_hub", {"sort_lane": f"L{rnd.randint(1, 20):02d}-{delivery_fac['province_id']}",
                                       "next_facility_id": nxt}, device=sorter, staff="SORTER")
        if misscan:   # INVALID_TRANSITION: quét "đến bưu cục đích" khi hàng còn nằm ở hub (trạng thái SORTED)
            t += rnd.uniform(0.01, 0.05) * fm
            bad = scan(t, delivery_fac, "arrived_at_destination_post_office", {"prev_facility_id": hub["facility_id"]})
            faults.label("S4", "INVALID_TRANSITION", datetime.fromisoformat(bad["event_time"]), sid, bad["event_id"],
                         f"arrived_at_destination_post_office khi vận đơn còn ở {hub['facility_id']}")
        t += rnd.uniform(0.05, 0.25) * fm
        scan(t, hub, "departed_hub", {"route_id": route, "next_facility_id": nxt})
        return t

    # STUCK quyết định trước và loại trừ MISROUTE / INVALID_TRANSITION, để lần cắt không xóa sự kiện có nhãn
    stuck = faults.roll("STUCK")
    t = sort_and_depart(t, o_hub, next_from_origin, route_id, misscan=not stuck and faults.roll("INVALID_TRANSITION"))

    # ---- Trung chuyển: hub gốc → hub đích; MISROUTE: xe đến nhầm hub rồi mới chuyển tiếp
    if not same_hub:
        if not stuck and faults.roll("MISROUTE"):
            wrong = refs.other_hub(o_hub["facility_id"], d_hub["facility_id"])
            t += rnd.uniform(0.4, 0.8) * lh
            bad = scan(t, wrong, "arrived_at_hub", {"route_id": route_id, "prev_facility_id": o_hub["facility_id"]})
            faults.label("S4", "MISROUTE", datetime.fromisoformat(bad["event_time"]), sid, bad["event_id"],
                         f"đến {wrong['facility_id']}, tuyến yêu cầu {d_hub['facility_id']}")
            t = sort_and_depart(t, wrong, d_hub["facility_id"], None)
            t += rnd.uniform(0.3, 0.6) * lh
            prev = wrong["facility_id"]
        else:
            t += rnd.uniform(0.6, 1.15) * lh
            prev = o_hub["facility_id"]
        scan(t, d_hub, "arrived_at_hub", {"route_id": route_id, "prev_facility_id": prev})
        t = sort_and_depart(t, d_hub, delivery_fac["facility_id"], None)

    # ---- Chặng cuối: giao hàng, tối đa 3 lần; không thành công thì hoàn
    t += rnd.uniform(0.05, 0.15) * lm
    scan(t, delivery_fac, "arrived_at_destination_post_office", {"prev_facility_id": d_hub["facility_id"]})
    returned = rnd.random() < 0.12
    failures = rnd.choices([0, 1, 2], weights=[80, 15, 5])[0] if not returned else rnd.choice([1, 3, 3])
    delivered = finished = None
    for attempt in range(1, failures + (0 if returned else 1) + 1):
        t += rnd.uniform(0.05, 0.3) * lm if attempt == 1 else rnd.uniform(20, 26) * H
        scan(t, delivery_fac, "dispatched_for_delivery", {"shipper_id": delivery_shipper, "attempt_no": attempt})
        t += rnd.uniform(0.05, 0.3) * lm
        if attempt > failures:
            fee_collected = final["total_fee_vnd"] if spec["fee_payer"] == "RECEIVER" else 0
            app(t, delivery_shipper, delivery_fac, "delivered", {
                "attempt_no": attempt, "recipient_relation": rnd.choice(_RELATIONS),
                "pod_type": rnd.choice(["OTP", "SIGNATURE", "PHOTO"]), "pod_ref": f"s3://pod/delivery/{sid}.jpg",
                "cod_collected_vnd": spec["cod"], "fee_collected_vnd": fee_collected,
                "payment_method": "NONE" if spec["cod"] + fee_collected == 0 else rnd.choice(["CASH", "CASH", "QR"])},
                spec["receiver_ward"])
            delivered = {"t": t, "shipper_id": delivery_shipper, "facility_id": delivery_fac["facility_id"],
                         "cod_collected_vnd": spec["cod"], "fee_collected_vnd": fee_collected}
            fee_deducted = final["total_fee_vnd"] if spec["fee_payer"] == "SENDER" else 0
            finished = {"t": t, "cod_vnd": spec["cod"], "fee_deducted_vnd": fee_deducted}
        else:
            reason = "RECEIVER_REFUSED" if returned and failures == 1 else \
                rnd.choice([r for r in _DELIVERY_FAILURES if r != "RECEIVER_REFUSED"])
            app(t, delivery_shipper, delivery_fac, "failed_delivery", {
                "attempt_no": attempt, "failure_reason_code": reason, "failure_note": _DELIVERY_FAILURES[reason],
                "reschedule_at": at(t + 22 * H).isoformat(), "call_attempts": rnd.randint(1, 3)}, spec["receiver_ward"])
    if returned:
        reason = "RECEIVER_REFUSED" if failures == 1 else "MAX_ATTEMPTS_REACHED"
        t += rnd.uniform(2, 8) * H
        scan(t, delivery_fac, "return_initiated", {"return_reason_code": reason})
        return_fee = round(final["main_fee_vnd"] * float(rule["return_fee_pct"]))
        finance(t + rnd.uniform(10, 60), "return_fee_charged", {
            "base_main_fee_vnd": final["main_fee_vnd"], "return_fee_pct": float(rule["return_fee_pct"]),
            "return_fee_vnd": return_fee})
        t += rnd.uniform(0.5, 1.0) * sla["total_hours"] * H
        scan(t, pickup_fac, "returned_to_sender", {"return_reason_code": reason})
        finished = {"t": t, "cod_vnd": 0, "fee_deducted_vnd": final["total_fee_vnd"] + return_fee}

    # STUCK: không còn sự kiện nào sau một lần quét ở giữa hành trình → vận đơn không kết thúc
    events.sort(key=lambda e: e["t"])
    if stuck:
        scans = [i for i, e in enumerate(events) if e["topic"] == TOPIC_TRACKING
                 and e["env"]["event_type"] != "returned_to_sender"]
        cut = rnd.choice(scans[:-1] or scans)
        last = events[cut]["env"]
        faults.label("S4", "STUCK", datetime.fromisoformat(last["event_time"]), sid, last["event_id"],
                     f"không có sự kiện nào sau {last['event_type']} tại {last['facility_id']}")
        events, delivered, finished = events[:cut + 1], None, None

    # LATE_EVENT / DUPLICATE_EVENT trên sự kiện S4 / S5; độ trễ tỉ lệ theo vòng đời
    span = events[-1]["t"]
    out = []
    for e in events:
        emit = e["t"]
        if e["topic"] != TOPIC_FINANCIAL:
            if faults.roll("LATE_EVENT"):
                emit += rnd.uniform(0.05, 0.4) * span
                faults.label(_source(e), "LATE_EVENT", datetime.fromisoformat(e["env"]["event_time"]), sid,
                             e["env"]["event_id"], f"{e['env']['event_type']} trễ {(emit - e['t']) / scale:.1f} giây thật")
            elif faults.roll("DUPLICATE_EVENT"):
                out.append((t0 + (emit + rnd.uniform(60, 1800)) / scale, e["topic"], e["key"], e["env"]))
                faults.label(_source(e), "DUPLICATE_EVENT", datetime.fromisoformat(e["env"]["event_time"]), sid,
                             e["env"]["event_id"], f"{e['env']['event_type']} gửi lại cùng event_id")
        out.append((t0 + emit / scale, e["topic"], e["key"], e["env"]))

    def wall(x):
        return x and {**x, "wall": t0 + x["t"] / scale}

    return {"events": out, "delivered": wall(delivered), "finished": wall(finished)}


def orphan_scan(refs, rnd: random.Random, at: datetime) -> tuple[str, str, dict]:
    """Lần quét cho một mã vận đơn không tồn tại (ORPHAN_EVENT). Số thứ tự 9xxxxxxx nằm ngoài dải
    `shipment_seq` của OMS nên không trùng đơn thật."""
    fac = refs.facilities[rnd.choice(rnd.choice(list(refs.po_by_prov.values())))]
    env = {"event_id": _uuid(), "event_type": "arrived_at_origin_post_office", "event_time": at.isoformat(),
           "processing_time": None, "schema_version": SCHEMA_VERSION,
           "shipment_id": pricing.shipment_id(at, 90_000_000 + rnd.randint(0, 9_999_999)), "source_system": "PDA",
           "device_id": f"PDA-{fac['facility_id']}-{rnd.randint(1, 20):02d}", "facility_id": fac["facility_id"],
           "facility_type": fac["facility_type"], "sequence_no": 1, "scanned_by": _staff(rnd, fac),
           "scan_weight_gram": rnd.choice([300, 500, 1000, 2000])}
    return TOPIC_TRACKING, fac["facility_id"], env


def _source(e: dict) -> str:
    return "S4" if e["topic"] == TOPIC_TRACKING else "S5"
