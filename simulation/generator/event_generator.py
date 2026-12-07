#!/usr/bin/env python3
import argparse
import csv
import heapq
import io
import itertools
import os
import random
import time
import uuid
from datetime import datetime, timezone

from simulation.generator.channels import (BulkChannel, KafkaChannel, OmsChannel, PartnerChannel, StdoutBulkChannel,
                                           StdoutKafkaChannel, StdoutOmsChannel, StdoutPartnerChannel)
from simulation.generator.lifecycle import (SCHEMA_VERSION, TOPIC_FINANCIAL, TOPIC_SHIPPER, orphan_scan, plan_lifecycle,
                                            transaction_id)
from simulation.ground_truth.faults import (Faults, S3LabelSink, StdoutLabelSink, bad_phone, noisy, parse_rates)
from simulation.oms import pricing
from simulation.oms.oms_seed import (DEFAULT_DSN, SERVICES, TZ, build_merchants, build_pricing_rules, build_sla_config,
                                     full_address, phone, street_address)
from simulation.reference import admin_units
from simulation.reference.admin_units import old_wards_for
from simulation.reference.catalog import _vn_name, build_catalog
from simulation.reference.reference import build_ward_delivery_facility

_SERVICE_WEIGHTS = [5, 30, 10, 40, 15]   # theo thứ tự SERVICES
_SHOPEE_SERVICE_CODE = {"SAMEDAY": "SD", "EXPRESS": "EXP", "NEXTDAY": "ND", "STANDARD": "STD", "ECONOMY": "ECO"}
_ITEMS = {
    "COSMETICS": ["Bộ dưỡng da 3 món", "Son dưỡng môi", "Nước hoa mini", "Kem chống nắng"],
    "FASHION": ["Áo thun", "Quần jean", "Váy liền", "Giày thể thao"],
    "ELECTRONICS": ["Tai nghe bluetooth", "Sạc dự phòng", "Chuột không dây", "Loa mini"],
    "HOME_APPLIANCE": ["Nồi chiên không dầu mini", "Máy xay sinh tố", "Bình giữ nhiệt"],
    "BOOKS": ["Sách kỹ năng", "Truyện tranh", "Giáo trình"],
    "TOYS": ["Bộ lắp ghép", "Gấu bông", "Xe điều khiển"],
    "FOOD": ["Cà phê rang xay", "Hạt điều", "Trà ô long"],
    "HEALTH": ["Vitamin tổng hợp", "Khẩu trang y tế", "Máy đo huyết áp"],
}
_FRAGILE = {"COSMETICS", "ELECTRONICS", "HOME_APPLIANCE"}
_CANCEL_REASONS = ["MERCHANT_REQUEST", "OUT_OF_STOCK", "CUSTOMER_CANCELLED", "DUPLICATE_ORDER"]
_DELIVERY_NOTES = [None, None, "Giao giờ hành chính", "Gọi trước khi giao", "Cho xem hàng"]
_FEE_FAULTS = ["STALE_PRICING_VERSION", "WRONG_INSURANCE"]   # + MISSING_REMOTE_FEE khi đơn đi vùng xa
# Header file nhập đơn hàng loạt (docs/data_samples.md §3.1)
BULK_HEADER = ["STT", "Mã đơn shop", "Tên người nhận", "SĐT người nhận", "Địa chỉ người nhận", "Tỉnh/Thành phố",
               "Quận/Huyện", "Phường/Xã", "Tên hàng", "Số lượng", "Khối lượng (gram)", "Dài (cm)", "Rộng (cm)",
               "Cao (cm)", "Giá trị hàng", "Tiền thu hộ (COD)", "Dịch vụ", "Người trả cước", "Ghi chú"]


class Refs:
    def __init__(self, rnd: random.Random):
        cat = build_catalog()
        self.rnd = rnd
        self.tz = TZ
        self.provinces = {p["province_id"]: p for p in cat["dim_province"]}
        self.wards = {w["ward_id"]: w for w in cat["dim_ward"]}
        self.wards_by_prov: dict[str, list[dict]] = {}
        for w in cat["dim_ward"]:
            self.wards_by_prov.setdefault(w["province_id"], []).append(w)

        self.facilities = {f["facility_id"]: f for f in cat["dim_facility"]}
        self.po_by_prov: dict[str, list[str]] = {}
        self.hubs_by_prov: dict[str, list[dict]] = {}
        for f in cat["dim_facility"]:
            if f["facility_type"] == "POST_OFFICE":
                self.po_by_prov.setdefault(f["province_id"], []).append(f["facility_id"])
            else:
                self.hubs_by_prov.setdefault(f["province_id"], []).append(f)
        self.delivery_po = {r["ward_id"]: r["facility_id"]
                            for r in build_ward_delivery_facility(cat["dim_ward"], cat["dim_facility"])}
        self.all_hubs = [h for hubs in self.hubs_by_prov.values() for h in hubs]
        self.route_by_pair = {(r["origin_hub_id"], r["destination_hub_id"]): r["route_id"] for r in cat["dim_route"]}
        self.shippers_by_fac: dict[str, list[str]] = {}
        for s in cat["dim_shipper"]:
            if s["is_active"]:
                self.shippers_by_fac.setdefault(s["facility_id"], []).append(s["shipper_id"])
        self.all_shippers = [s for ss in self.shippers_by_fac.values() for s in ss]
        self.order_provs = list(self.po_by_prov)
        self.order_weights = [len(self.po_by_prov[p]) for p in self.order_provs]

        self.merchants = [m for m in build_merchants(cat) if m["status"] == "ACTIVE"]
        self.rules = build_pricing_rules()
        self.sla = {(s["service_type_id"], s["zone_type"]): s for s in build_sla_config()}
        self.service_names = {s["service_type_id"]: s["service_name"] for s in cat["dim_service_type"]}
        self._order_ref_seq: dict[tuple[str, str], itertools.count] = {}
        self.recent_oms: dict[str, list[dict]] = {}   # merchant_id → đơn OMS gần đây (nguồn cho dòng trùng S3)

    def pick_province(self) -> str:
        return self.rnd.choices(self.order_provs, weights=self.order_weights, k=1)[0]

    def pick_po(self, ward: dict) -> str:
        """Bưu cục phát theo ref_ward_delivery_facility (cùng quy tắc với bước chuẩn hóa)."""
        return self.delivery_po[ward["ward_id"]]

    def pick_hubs(self, sender_prov: str, receiver_prov: str) -> tuple[dict, dict, str | None]:
        """(hub gốc, hub đích, route_id). Ưu tiên cặp hub có tuyến trong dim_route; không có thì route_id = None."""
        pairs = [(o, d) for o in self.hubs_by_prov[sender_prov] for d in self.hubs_by_prov[receiver_prov]
                 if (o["facility_id"], d["facility_id"]) in self.route_by_pair]
        o, d = self.rnd.choice(pairs) if pairs else (self.rnd.choice(self.hubs_by_prov[sender_prov]),
                                                      self.rnd.choice(self.hubs_by_prov[receiver_prov]))
        return o, d, self.route_by_pair.get((o["facility_id"], d["facility_id"]))

    def other_hub(self, *exclude: str) -> dict:
        return self.rnd.choice([h for h in self.all_hubs if h["facility_id"] not in exclude])

    def pick_shipper(self, facility_id: str) -> str:
        return self.rnd.choice(self.shippers_by_fac.get(facility_id) or self.all_shippers)

    def next_order_ref(self, merchant_id: str, now: datetime) -> str:
        """Mã đơn của shop, gồm phút tạo đơn: hai lần chạy (bộ đếm đều bắt đầu từ 1) không trùng mã."""
        minute = f"{now:%y%m%d%H%M}"
        seq = self._order_ref_seq.setdefault((merchant_id, minute), itertools.count(1))
        return f"{merchant_id[-4:]}-{minute}-{next(seq):03d}"

    def remember_oms(self, order: dict) -> None:
        recent = self.recent_oms.setdefault(order["merchant_id"], [])
        recent.append(order)
        del recent[:-20]


def _hours(rnd, lo, hi):
    """Một độ trễ trong [lo, hi] giờ, đổi ra giây (thời gian mô phỏng, trước khi nén)."""
    return rnd.uniform(lo, hi) * 3600.0


def _pick_receiver_ward(refs: Refs, rnd: random.Random, merchant: dict) -> dict:
    prov = merchant["pickup_province_id"] if rnd.random() < 0.3 else refs.pick_province()
    return rnd.choice(refs.wards_by_prov[prov])


def _pick_goods(rnd: random.Random) -> tuple:
    """(dịch vụ, ngành hàng, cân gram, (D, R, C), giá trị khai báo, COD)."""
    dims = (rnd.randint(10, 50), rnd.randint(10, 40), rnd.randint(5, 30)) if rnd.random() < 0.8 else (None,) * 3
    declared = rnd.randint(50, 3_000) * 1000
    return (rnd.choices(SERVICES, weights=_SERVICE_WEIGHTS, k=1)[0], rnd.choice(list(_ITEMS)),
            rnd.choice([300, 500, 800, 1000, 1200, 1500, 2000, 3000, 5000]), dims,
            declared, declared if rnd.random() < 0.7 else 0)


def _quote_with_fault(refs, faults, service, zone, now, weight, dims, declared, cod, discount):
    """(báo giá gửi cho khách, lỗi cước đã tiêm hoặc None, tổng cước đúng)."""
    args = (weight, *dims, declared, cod, discount)
    correct = pricing.quote(pricing.find_rule(refs.rules, service, zone, now), zone, *args)
    fault = faults.pick(_FEE_FAULTS + (["MISSING_REMOTE_FEE"] if zone == "REMOTE" else []))
    if fault is None:
        return correct, None, correct["total_fee_vnd"]
    return pricing.faulty_quote(fault, refs.rules, service, zone, now, *args), fault, correct["total_fee_vnd"]


def plan_oms_order(refs: Refs, rnd: random.Random, now: datetime, scale: float,
                   update_pct: float, cancel_pct: float, faults: Faults) -> dict:
    """Đơn OMS (chưa có shipment_id), các UPDATE về sau [(offset giây mô phỏng, cột thay đổi)],
    lỗi cước đã tiêm (nếu có) và `spec` cho vòng đời."""
    m = rnd.choice(refs.merchants)
    sender_ward = refs.wards[m["pickup_ward_id"]]
    receiver_ward = _pick_receiver_ward(refs, rnd, m)
    receiver_prov = receiver_ward["province_id"]
    service, category, weight, dims, declared, cod = _pick_goods(rnd)

    zone = pricing.zone_type(sender_ward, receiver_ward)
    sla = refs.sla[(service, zone)]
    quote, fee_fault, correct_total = _quote_with_fault(refs, faults, service, zone, now, weight, dims, declared,
                                                        cod, m["discount_pct"])
    order = {
        "merchant_id": m["merchant_id"], "merchant_order_ref": refs.next_order_ref(m["merchant_id"], now),
        "source_channel": rnd.choice(["OMS_WEB", "OMS_WEB", "OMS_APP"]),
        "service_type_id": service, "status": "CREATED",
        "sender_name": m["merchant_name"], "sender_phone": m["phone"], "sender_address": m["pickup_address"],
        "sender_province_id": m["pickup_province_id"], "sender_ward_id": m["pickup_ward_id"],
        "pickup_facility_id": m["default_facility_id"],
        "receiver_name": _vn_name(rnd), "receiver_phone": phone(rnd),
        "receiver_address": full_address(rnd, receiver_ward, refs.provinces[receiver_prov]),
        "receiver_province_id": receiver_prov, "receiver_ward_id": receiver_ward["ward_id"],
        "delivery_facility_id": refs.pick_po(receiver_ward),
        "item_description": rnd.choice(_ITEMS[category]), "item_category": category,
        "item_quantity": rnd.randint(1, 3), "weight_gram": weight,
        "length_cm": dims[0], "width_cm": dims[1], "height_cm": dims[2],
        "is_fragile": category in _FRAGILE and rnd.random() < 0.5,
        "declared_value_vnd": declared, "cod_amount_vnd": cod,
        "fee_payer": "SENDER" if rnd.random() < 0.7 else "RECEIVER",
        **quote,
        "promised_delivery_at": pricing.promised_delivery_at(now, sla, scale),
        "pickup_note": None, "delivery_note": rnd.choice(_DELIVERY_NOTES), "cancel_reason": None,
        "created_at": now, "updated_at": now,
    }

    updates, cancelled = [], False
    if rnd.random() < cancel_pct:   # hủy trước khi lấy hàng → vòng đời dừng
        cancelled = True
        updates.append((_hours(rnd, 0.1, 0.9 * sla["pickup_hours"]),
                        {"status": "CANCELLED", "cancel_reason": rnd.choice(_CANCEL_REASONS)}))
    elif rnd.random() < update_pct:  # đổi SĐT hoặc số nhà người nhận (cùng xã → không đổi cước)
        if rnd.random() < 0.5:
            change = {"receiver_phone": phone(rnd)}
        else:
            change = {"receiver_address": order["receiver_address"].replace(
                order["receiver_address"].split(", ")[0], street_address(rnd), 1)}
        updates.append((_hours(rnd, 0.05 * sla["total_hours"], 0.6 * sla["total_hours"]), change))
    spec = {"merchant": m, "sender_ward": sender_ward, "receiver_ward": receiver_ward,
            "pickup_facility": m["default_facility_id"], "delivery_facility": order["delivery_facility_id"],
            "service_type_id": service, "zone": zone, "weight": weight, "dims": dims, "declared": declared,
            "cod": cod, "fee_payer": order["fee_payer"], "quote": quote}
    return {"order": order, "updates": updates, "cancelled": cancelled, "spec": spec,
            "fee_fault": fee_fault and (fee_fault, correct_total)}


def _partner_address(refs: Refs, rnd: random.Random, street: str, ward: dict, legacy_pct: float) -> dict:
    """Địa chỉ gửi qua S2 / S3: viết theo địa giới mới, hoặc theo địa giới cũ nếu xã mới có xã cũ không bị chia."""
    old_wards = old_wards_for(ward["ward_id"])
    if old_wards and rnd.random() < legacy_pct:
        old, units = rnd.choice(old_wards), admin_units.load()
        district = units["legacy_districts"][old["district_id"].split("_D")[1]]["district_name"]
        province = units["legacy_provinces"][old["province_code"]]["province_name"]
        return {"line1": street, "ward": old["ward_name"], "district": district, "province": province,
                "full": f"{street}, {old['ward_name']}, {district}, {province}"}
    province = refs.provinces[ward["province_id"]]["province_name_short"]
    return {"line1": street, "ward": ward["ward_name"], "district": None, "province": province,
            "full": f"{street}, {ward['ward_name']}, {province}"}


def _noise(addr: dict, kinds: list[str]) -> dict:
    return {k: noisy(v, kinds) if k != "line1" else v for k, v in addr.items()}


def _address_label(addr: dict, kinds: list[str]) -> str | None:
    """detail của nhãn ADDRESS_NOISE; None nếu địa chỉ mới, không nhiễu (không cần nhãn)."""
    scheme = "LEGACY" if addr["district"] else "2025"
    return None if scheme == "2025" and not kinds else f"scheme={scheme};noise={'+'.join(kinds) or 'NONE'}"


def _partner_phone(rnd: random.Random, number: str) -> str:
    """Đối tác / shop không chuẩn hóa SĐT: có thể có khoảng trắng hoặc đầu +84."""
    return rnd.choice([number, f"{number[:4]} {number[4:7]} {number[7:]}",
                       f"+84 {number[1:4]} {number[4:7]} {number[7:]}"])


def plan_partner_order(refs: Refs, rnd: random.Random, now: datetime, legacy_pct: float, faults: Faults) -> dict:
    """Request theo schema riêng của Shopee / TikTok Shop (docs/data_samples.md §2.1–§2.2), kèm lỗi tiêm.

    Trả về partner, payload, headers (X-Sim-Fault), spec cho vòng đời, `reject` (lỗi làm request bị từ
    chối), `fee_fault` và `address` (detail nhãn ADDRESS_NOISE) để ghi nhãn sau khi gateway phản hồi.
    """
    m = rnd.choice(refs.merchants)
    receiver_ward = _pick_receiver_ward(refs, rnd, m)
    service, category, weight, dims, declared, cod = _pick_goods(rnd)
    item, qty = rnd.choice(_ITEMS[category]), rnd.randint(1, 3)
    sender = _partner_address(refs, rnd, m["pickup_address"].rsplit(", ", 2)[0], refs.wards[m["pickup_ward_id"]], legacy_pct)
    receiver = _partner_address(refs, rnd, street_address(rnd), receiver_ward, legacy_pct)
    receiver_name, receiver_phone, buyer_pays = _vn_name(rnd), _partner_phone(rnd, phone(rnd)), rnd.random() < 0.3

    reject = faults.pick(["INVALID_PHONE", "MISSING_FIELD"])
    kinds = []
    if not reject and faults.roll("ADDRESS_NOISE"):
        kinds = rnd.sample(["ABBREV", "NO_DIACRITICS"], rnd.randint(1, 2))
        receiver = _noise(receiver, kinds)
    zone = pricing.zone_type(refs.wards[m["pickup_ward_id"]], receiver_ward)
    if reject:
        quote, fee_fault, correct_total = None, None, None
    else:
        quote, fee_fault, correct_total = _quote_with_fault(refs, faults, service, zone, now, weight, dims, declared,
                                                            cod, m["discount_pct"])
    if reject == "INVALID_PHONE":
        receiver_phone = bad_phone(rnd)

    if rnd.random() < 0.5:
        partner, payload = "shopee", {
            "order_sn": f"{now:%y%m%d}{rnd.randbytes(3).hex().upper()}",
            "shop": {"shop_id": int(m["merchant_id"][-6:]), "merchant_code": m["merchant_id"]},
            "create_time": int(now.timestamp()), "service_code": _SHOPEE_SERVICE_CODE[service],
            "pickup": {"name": m["merchant_name"], "phone": _partner_phone(rnd, m["phone"]), "full_address": sender["full"]},
            "recipient": {"name": receiver_name, "phone": receiver_phone, "full_address": receiver["full"],
                          "city": receiver["province"], "district": receiver["district"], "ward": receiver["ward"]},
            "parcel": {"weight_kg": weight / 1000,
                       "dimension_cm": {"l": dims[0], "w": dims[1], "h": dims[2]} if dims[0] else None,
                       "items": [{"name": item, "qty": qty, "price": declared // qty}]},
            "cod_amount": cod, "item_value": declared, "fee_paid_by": "buyer" if buyer_pays else "seller",
        }
        party, fields = payload["recipient"], {"name": "name", "phone": "phone", "address": "full_address"}
    else:
        def money(amount):
            return {"amount": str(amount), "currency": "VND"}

        def address(a):
            return {"line1": a["line1"], "ward": a["ward"], "district": a["district"], "province": a["province"]}

        partner, payload = "tiktok", {
            "orderId": str(rnd.randint(10 ** 14, 10 ** 15 - 1)), "sellerId": m["merchant_id"],
            "createdAt": now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "shippingService": service,
            "sender": {"contactName": m["merchant_name"], "contactPhone": _partner_phone(rnd, m["phone"]), "address": address(sender)},
            "receiver": {"contactName": receiver_name, "contactPhone": receiver_phone, "address": address(receiver)},
            "package": {"weightGram": str(weight), "lengthCm": dims[0], "widthCm": dims[1], "heightCm": dims[2]},
            "items": [{"skuName": item, "quantity": qty, "unitPrice": money(declared // qty)}],
            "codAmount": money(cod), "declaredValue": money(declared), "payer": "BUYER" if buyer_pays else "SELLER",
        }
        party, fields = payload["receiver"], {"name": "contactName", "phone": "contactPhone", "address": "line1"}
    detail = None
    if reject == "MISSING_FIELD":   # bỏ trống một trường bắt buộc của người nhận
        which = rnd.choice(list(fields))
        target = party["address"] if (partner == "tiktok" and which == "address") else party
        del target[fields[which]]
        detail = f"thiếu {which} người nhận"
    elif reject == "INVALID_PHONE":
        detail = f"SĐT người nhận {receiver_phone}"
    spec = {"merchant": m, "sender_ward": refs.wards[m["pickup_ward_id"]], "receiver_ward": receiver_ward,
            "pickup_facility": m["default_facility_id"], "delivery_facility": refs.pick_po(receiver_ward),
            "service_type_id": service, "zone": zone, "weight": weight, "dims": dims, "declared": declared,
            "cod": cod, "fee_payer": "RECEIVER" if buyer_pays else "SENDER", "quote": quote}
    return {"partner": partner, "payload": payload, "headers": {"X-Sim-Fault": fee_fault} if fee_fault else {},
            "spec": spec, "reject": reject and (reject, detail), "fee_fault": fee_fault and (fee_fault, correct_total),
            "address": _address_label(receiver, kinds), "address_noised": bool(kinds),
            "expected_ward": receiver_ward["ward_id"]}


def _oms_row(order: dict, stt: int, refs: Refs) -> tuple[dict, str]:
    """Dòng CSV chép lại một đơn đã tạo trên OMS (shop upload trùng): cùng Mã đơn shop, người nhận, hàng."""
    ward = refs.wards[order["receiver_ward_id"]]
    return {
        "STT": stt, "Mã đơn shop": order["merchant_order_ref"], "Tên người nhận": order["receiver_name"],
        "SĐT người nhận": order["receiver_phone"], "Địa chỉ người nhận": order["receiver_address"].rsplit(", ", 1)[0],
        "Tỉnh/Thành phố": refs.provinces[ward["province_id"]]["province_name_short"], "Quận/Huyện": "",
        "Phường/Xã": ward["ward_name"], "Tên hàng": order["item_description"], "Số lượng": order["item_quantity"],
        "Khối lượng (gram)": order["weight_gram"], "Dài (cm)": order["length_cm"] or "",
        "Rộng (cm)": order["width_cm"] or "", "Cao (cm)": order["height_cm"] or "",
        "Giá trị hàng": order["declared_value_vnd"], "Tiền thu hộ (COD)": order["cod_amount_vnd"],
        "Dịch vụ": refs.service_names[order["service_type_id"]],
        "Người trả cước": "Người gửi" if order["fee_payer"] == "SENDER" else "Người nhận",
        "Ghi chú": order["delivery_note"] or "",
    }, ward["ward_id"]


def plan_bulk_file(refs: Refs, rnd: random.Random, now: datetime, legacy_pct: float,
                   faults: Faults) -> tuple[str, list[dict], list[str]]:
    """(đường dẫn trên landing/, các dòng CSV, ward_id đúng của từng dòng) cho một file shop upload (§3.1).

    File của shop không có cột người gửi: người gửi là shop ở đường dẫn file. Nhãn ghi ngay (record_ref
    là `đường_dẫn#row=N`), vì file không cần chờ phản hồi.
    """
    with_history = [m for m in refs.merchants if refs.recent_oms.get(m["merchant_id"])]
    m = rnd.choice(with_history if with_history and rnd.random() < 0.7 else refs.merchants)
    mid = m["merchant_id"]
    key = f"landing/bulk_orders/{mid}/{now:%Y-%m-%d}/{mid}_{now:%Y%m%d_%H%M%S}.csv"
    oms_orders = list(refs.recent_oms.get(mid, []))
    rows, wards = [], []
    for stt in range(1, rnd.randint(5, 20) + 1):
        ref = f"{key}#row={stt}"
        if oms_orders and faults.roll("CROSS_CHANNEL_DUPLICATE"):
            order = oms_orders.pop(rnd.randrange(len(oms_orders)))
            row, ward_id = _oms_row(order, stt, refs)
            rows.append(row)
            wards.append(ward_id)
            faults.label("S3", "CROSS_CHANNEL_DUPLICATE", now, order["shipment_id"], ref,
                         f"dòng {stt} = đơn {order['source_channel']} {order['merchant_order_ref']}")
            continue
        ward = _pick_receiver_ward(refs, rnd, m)
        service, category, weight, dims, declared, cod = _pick_goods(rnd)
        street = street_address(rnd)
        addr = _partner_address(refs, rnd, street, ward, legacy_pct)
        row = {
            "STT": stt, "Mã đơn shop": refs.next_order_ref(mid, now), "Tên người nhận": _vn_name(rnd),
            "SĐT người nhận": _partner_phone(rnd, phone(rnd)), "Địa chỉ người nhận": f"{street}, {addr['ward']}",
            "Tỉnh/Thành phố": addr["province"], "Quận/Huyện": addr["district"] or "", "Phường/Xã": addr["ward"],
            "Tên hàng": rnd.choice(_ITEMS[category]), "Số lượng": rnd.randint(1, 3), "Khối lượng (gram)": weight,
            "Dài (cm)": dims[0] or "", "Rộng (cm)": dims[1] or "", "Cao (cm)": dims[2] or "",
            "Giá trị hàng": declared, "Tiền thu hộ (COD)": cod, "Dịch vụ": refs.service_names[service],
            "Người trả cước": "Người gửi" if rnd.random() < 0.7 else "Người nhận",
            "Ghi chú": rnd.choice(_DELIVERY_NOTES) or "",
        }
        reject = faults.pick(["INVALID_PHONE", "MISSING_FIELD", "NON_POSITIVE_WEIGHT", "NEGATIVE_COD"])
        if reject == "INVALID_PHONE":
            row["SĐT người nhận"] = bad_phone(rnd)
            detail = f"dòng {stt}, `{row['SĐT người nhận']}`"
        elif reject == "MISSING_FIELD":
            col = rnd.choice(["Tên người nhận", "SĐT người nhận", "Địa chỉ người nhận"])
            row[col] = ""
            detail = f"dòng {stt}, trống cột {col}"
        elif reject == "NON_POSITIVE_WEIGHT":
            row["Khối lượng (gram)"] = rnd.choice([0, -weight])
            detail = f"dòng {stt}, `{row['Khối lượng (gram)']}`"
        elif reject == "NEGATIVE_COD":
            row["Tiền thu hộ (COD)"] = -(cod or declared)
            detail = f"dòng {stt}, `{row['Tiền thu hộ (COD)']}`"
        if reject:
            faults.label("S3", reject, now, None, ref, detail)
        elif faults.roll("ADDRESS_NOISE"):
            kinds = rnd.sample(["ABBREV", "NO_DIACRITICS", "MISSING_WARD"], rnd.randint(1, 2))
            row["Địa chỉ người nhận"] = noisy(row["Địa chỉ người nhận"], kinds)
            for col in ("Tỉnh/Thành phố", "Quận/Huyện", "Phường/Xã"):
                row[col] = noisy(row[col], kinds)
            if "MISSING_WARD" in kinds:   # thiếu cấp xã ở cột riêng, tên xã chỉ còn trong địa chỉ tự do
                row["Phường/Xã"] = ""
            faults.label("S3", "ADDRESS_NOISE", now, None, ref, _address_label(addr, kinds), ward["ward_id"])
        elif addr["district"]:
            faults.label("S3", "ADDRESS_NOISE", now, None, ref, _address_label(addr, []), ward["ward_id"],
                         injected=False)
        rows.append(row)
        wards.append(ward["ward_id"])
    return key, rows, wards


def bulk_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=BULK_HEADER)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


class Money:
    """Gom tiền theo ca (S5 cod_remitted) và theo kỳ đối soát (S7 merchant_settlement)."""

    def __init__(self, refs: Refs, rnd: random.Random, faults: Faults, start: float, scale: float):
        self.refs, self.rnd, self.faults, self.start = refs, rnd, faults, start
        self.shift = 12 * 3600 / scale
        self.day = 24 * 3600 / scale
        self.remits: dict[tuple, list[dict]] = {}       # (ca, shipper, bưu cục) → các dòng
        self.settlements: dict[tuple, list[dict]] = {}  # (merchant, kỳ) → các dòng
        self.payout = {m["merchant_id"]: m for m in refs.merchants}
        self._remit_seq = itertools.count(1)

    def _period_len(self, merchant_id: str) -> float:
        return self.day * (7 if self.payout[merchant_id]["payout_cycle"] == "WEEKLY" else 1)

    def add(self, sid: str, merchant_id: str, lc: dict) -> None:
        d = lc["delivered"]
        if d and d["cod_collected_vnd"] + d["fee_collected_vnd"] > 0:
            k = (int((d["wall"] - self.start) // self.shift), d["shipper_id"], d["facility_id"])
            self.remits.setdefault(k, []).append({"shipment_id": sid, "cod_collected_vnd": d["cod_collected_vnd"],
                                                  "fee_collected_vnd": d["fee_collected_vnd"]})
        f = lc["finished"]
        if f:
            k = (merchant_id, int((f["wall"] - self.start) // self._period_len(merchant_id)))
            self.settlements.setdefault(k, []).append({"shipment_id": sid, "cod_vnd": f["cod_vnd"],
                                                       "fee_deducted_vnd": f["fee_deducted_vnd"],
                                                       "net_vnd": f["cod_vnd"] - f["fee_deducted_vnd"]})

    def due(self, now: float, final: bool = False) -> list[tuple[str, str, dict]]:
        """Các sự kiện nộp tiền / đối soát đến hạn: [(topic, key, envelope)]. `final`: gom nốt khi dừng."""
        out = []
        for k in [k for k in self.remits if final or self.start + (k[0] + 1) * self.shift <= now]:
            idx, shipper, fac = k
            lines = self.remits.pop(k)
            end = datetime.fromtimestamp(min(now, self.start + (idx + 1) * self.shift), TZ)
            expected = sum(x["cod_collected_vnd"] + x["fee_collected_vnd"] for x in lines)
            remit_id = f"RM-{end:%Y%m%d}-{fac}-{next(self._remit_seq):04d}"
            remitted = expected
            if self.faults.roll("COD_SHORTFALL"):
                remitted = expected - max(1000, round(expected * self.rnd.uniform(0.1, 0.3), -3))
                self.faults.label("S5", "COD_SHORTFALL", end, None, remit_id,
                                  f"phiếu nộp {remit_id} thiếu {expected - remitted}", expected)
            out.append((TOPIC_SHIPPER, shipper, {
                "event_id": None, "event_type": "cod_remitted", "event_time": end.isoformat(),
                "schema_version": SCHEMA_VERSION, "shipment_id": None, "source_system": "SHIPPER_APP",
                "device_id": f"APP-{shipper}", "shipper_id": shipper, "facility_id": fac, "gps_lat": None,
                "gps_lon": None, "remit_id": remit_id, "shift_date": f"{end:%Y-%m-%d}", "shipments": lines,
                "expected_total_vnd": expected, "remitted_total_vnd": remitted,
                "received_by": f"STF_{self.refs.facilities[fac]['province_id']}_{self.rnd.randint(1, 3000):04d}"}))
        for k in [k for k in self.settlements
                  if final or self.start + (k[1] + 1) * self._period_len(k[0]) <= now]:
            mid, idx = k
            lines, plen = self.settlements.pop(k), self._period_len(mid)
            begin = datetime.fromtimestamp(self.start + idx * plen, TZ)
            end = datetime.fromtimestamp(min(now, self.start + (idx + 1) * plen), TZ)
            totals = {f"total_{c}": sum(x[c] for x in lines) for c in ("cod_vnd", "fee_deducted_vnd", "net_vnd")}
            out.append((TOPIC_FINANCIAL, mid, {
                "event_id": None, "event_type": "merchant_settlement", "event_time": end.isoformat(),
                "schema_version": SCHEMA_VERSION, "shipment_id": None, "source_system": "FINANCE",
                "transaction_id": transaction_id(end), "merchant_id": mid,
                "settlement_id": f"ST-{end:%Y%m%d%H%M%S}-{mid}", "period": f"{begin.isoformat()}/{end.isoformat()}",
                "lines": lines, **totals, "bank_account_no": self.payout[mid]["bank_account_no"]}))
        return out


def run(oms, partner, bulk, kafka, refs, rnd, faults, args):
    """Bộ lập lịch theo giờ thật: mỗi đơn tạo ngay; UPDATE OMS và sự kiện vận hành đặt tại
    created_wall + offset/scale. File S3 sinh theo chu kỳ riêng (`--bulk-interval` giây thật)."""
    scale = args.time_scale
    heap = []  # (emit_wall, tie, kind, a, b): ("upd", shipment_id, cột) | ("evt", (topic, key), envelope)
    tie = itertools.count()
    start = time.time()
    money = Money(refs, rnd, faults, start, scale)
    next_create, next_bulk, next_money = start, start + args.bulk_interval, start
    create_interval = 1.0 / args.rate
    n = dict.fromkeys(["oms_created", "oms_updated", "partner_accepted", "partner_rejected",
                       "partner_rejected_unexpected", "bulk_files", "bulk_rows", "events_sent"], 0)
    accepting = True

    def schedule(lc):
        for emit, topic, key, env in lc["events"]:
            heapq.heappush(heap, (emit, next(tie), "evt", (topic, key), env))

    def orphan(now_dt):   # sự kiện quét cho mã vận đơn không tồn tại
        if faults.roll("ORPHAN_EVENT"):
            emit = now + _hours(rnd, 0, 2) / scale
            topic, key, env = orphan_scan(refs, rnd, datetime.fromtimestamp(emit, TZ))
            faults.label("S4", "ORPHAN_EVENT", datetime.fromisoformat(env["event_time"]), env["shipment_id"],
                         env["event_id"], f"quét mã {env['shipment_id']} không có đơn")
            heapq.heappush(heap, (emit, next(tie), "evt", (topic, key), env))

    while True:
        now = time.time()

        if accepting and args.duration and (now - start) >= args.duration:
            accepting = False
        if accepting and now >= next_create:
            now_dt = datetime.fromtimestamp(now, TZ)
            if rnd.random() < args.partner_share:
                p = plan_partner_order(refs, rnd, now_dt, args.legacy_pct, faults)
                res = partner.post_order(p["partner"], p["payload"], p["headers"], expect_reject=bool(p["reject"]))
                if res["status"] == "ACCEPTED":
                    n["partner_accepted"] += 1
                    sid = res["tracking_number"]
                    if p["fee_fault"]:
                        faults.label("S2", p["fee_fault"][0], now_dt, sid, sid, f"X-Sim-Fault {p['fee_fault'][0]}",
                                     p["fee_fault"][1])
                    if p["address"]:
                        faults.label("S2", "ADDRESS_NOISE", now_dt, sid, sid, p["address"], p["expected_ward"],
                                     injected=p["address_noised"])
                    spec = {**p["spec"], "shipment_id": sid, "quote": res.get("quote") or p["spec"]["quote"]}
                    lc = plan_lifecycle(refs, rnd, spec, now, scale, faults)
                    schedule(lc)
                    money.add(sid, spec["merchant"]["merchant_id"], lc)
                    orphan(now_dt)
                else:
                    n["partner_rejected"] += 1
                    if p["reject"]:
                        faults.label("S2", p["reject"][0], now_dt, None, f"{p['partner']}:{res['request_id']}",
                                     p["reject"][1])
                    else:   # vd địa chỉ nhiễu đến mức gateway không tra được tỉnh
                        n["partner_rejected_unexpected"] += 1
            else:
                o = plan_oms_order(refs, rnd, now_dt, scale, args.update_pct, args.cancel_pct, faults)
                sid = oms.next_shipment_id(now_dt)
                order = {"shipment_id": sid, **o["order"]}
                oms.insert_order(order)
                n["oms_created"] += 1
                if o["fee_fault"]:
                    faults.label("S1", o["fee_fault"][0], now_dt, sid, sid, f"báo giá lỗi {o['fee_fault'][0]}",
                                 o["fee_fault"][1])
                for offset, fields in o["updates"]:
                    heapq.heappush(heap, (now + offset / scale, next(tie), "upd", sid, fields))
                if not o["cancelled"]:
                    refs.remember_oms(order)
                    lc = plan_lifecycle(refs, rnd, {**o["spec"], "shipment_id": sid}, now, scale, faults)
                    schedule(lc)
                    money.add(sid, order["merchant_id"], lc)
                    orphan(now_dt)
            next_create += create_interval
        if accepting and args.bulk_interval and now >= next_bulk:
            key, rows, _ = plan_bulk_file(refs, rnd, datetime.fromtimestamp(now, TZ), args.legacy_pct, faults)
            bulk.put_file(key, bulk_csv(rows))
            n["bulk_files"] += 1
            n["bulk_rows"] += len(rows)
            next_bulk += args.bulk_interval
        if now >= next_money:   # nộp tiền cuối ca / đối soát theo kỳ đến hạn
            for topic, key, env in money.due(now):
                heapq.heappush(heap, (now, next(tie), "evt", (topic, key), {**env, "event_id": str(uuid.uuid4())}))
            next_money = now + min(money.shift, 1.0)

        while heap and heap[0][0] <= now:
            emit_wall, _, kind, a, b = heapq.heappop(heap)
            if kind == "upd":
                oms.update_order(a, {**b, "updated_at": datetime.fromtimestamp(emit_wall, TZ)})
                n["oms_updated"] += 1
            else:
                kafka.send(a[0], a[1], {**b, "processing_time": datetime.now(TZ).isoformat()})
                n["events_sent"] += 1

        if not accepting and not heap:   # chờ hết sự kiện đã lên lịch rồi mới dừng
            final = money.due(time.time(), final=True)   # kỳ / ca còn dở: chốt tại thời điểm dừng
            for topic, key, env in final:
                kafka.send(topic, key, {**env, "event_id": str(uuid.uuid4()), "processing_time": datetime.now(TZ).isoformat()})
                n["events_sent"] += 1
            break
        time.sleep(0.005)

    for ch in (oms, partner, bulk, kafka):
        ch.close()
    print(f"Done in {time.time() - start:.0f}s: " + " ".join(f"{k}={v}" for k, v in n.items()))
    print(faults.summary())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=2.0, help="Đơn tạo mỗi giây")
    ap.add_argument("--duration", type=int, default=600, help="Số giây tạo đơn (0 = vô hạn)")
    ap.add_argument("--time-scale", type=float, default=2000.0, help="Hệ số nén thời gian vòng đời")
    ap.add_argument("--update-pct", type=float, default=0.05, help="Tỉ lệ đơn bị sửa SĐT / địa chỉ")
    ap.add_argument("--cancel-pct", type=float, default=0.03, help="Tỉ lệ đơn bị hủy trước lấy hàng")
    ap.add_argument("--partner-share", type=float, default=0.4, help="Tỉ lệ đơn đi qua S2 Partner API")
    ap.add_argument("--legacy-pct", type=float, default=0.3, help="Tỉ lệ địa chỉ S2 / S3 viết theo địa giới cũ")
    ap.add_argument("--bulk-interval", type=float, default=30.0,
                    help="Cứ mỗi bấy nhiêu giây thật một shop upload một file CSV (S3); 0 = tắt")
    ap.add_argument("--fault-rate", action="append", metavar="TYPE=RATE",
                    help="Đổi tỉ lệ một loại lỗi (lặp được); ALL=0 tắt mọi lỗi. Mặc định: simulation/ground_truth/faults.py")
    ap.add_argument("--run-id", default=datetime.now(TZ).strftime("%Y%m%d%H%M%S"), help="Mã lần chạy, ghi vào nhãn")
    ap.add_argument("--bucket", default=os.environ.get("LAKEHOUSE_BUCKET", "lakehouse"),
                    help="Bucket chứa landing/ và sim_labels/")
    ap.add_argument("--seed", type=int, default=None, help="RNG seed")
    ap.add_argument("--dsn", default=os.environ.get("OMS_DSN", DEFAULT_DSN))
    ap.add_argument("--gateway-url", default=os.environ.get("GATEWAY_URL", "http://localhost:8000"))
    ap.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--dry-run", action="store_true", help="In ra stdout thay vì ghi Postgres / gateway / MinIO / Kafka")
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    print("Building catalog / indexes …")
    refs = Refs(rnd)
    if args.dry_run:
        oms, partner, bulk, kafka = StdoutOmsChannel(), StdoutPartnerChannel(), StdoutBulkChannel(), StdoutKafkaChannel()
        sink = StdoutLabelSink()
    else:
        oms, partner = OmsChannel(args.dsn), PartnerChannel(args.gateway_url, args.time_scale)
        bulk, kafka = BulkChannel(args.bucket), KafkaChannel(args.kafka_bootstrap)
        sink = S3LabelSink(args.bucket, args.run_id)
    faults = Faults(parse_rates(args.fault_rate), rnd, sink, args.run_id)

    print(f"Generating run {args.run_id}: rate={args.rate} ship/s, scale={args.time_scale}x, "
          f"update={args.update_pct:.0%}, cancel={args.cancel_pct:.0%}, partner={args.partner_share:.0%}, "
          f"legacy={args.legacy_pct:.0%}, bulk every {args.bulk_interval or '-'}s, duration={args.duration or 'inf'}")
    try:
        run(oms, partner, bulk, kafka, refs, rnd, faults, args)
    finally:
        sink.close()


if __name__ == "__main__":
    main()
