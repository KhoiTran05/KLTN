"""Xuất ca kiểm thử báo giá từ pricing.py cho bản Java (pipeline/normalize-core).

Bản Java phải ra đúng từng đồng / từng micro giây như bản Python, nên mọi ca ở đây là đầu vào kèm kết
quả của pricing.py. Chạy lại sau mỗi lần sửa pricing.py hoặc bảng giá:

    python -m simulation.oms.export_pricing_cases
"""
from __future__ import annotations

import json
import os
import random
from datetime import datetime, timedelta

from simulation.oms import pricing
from simulation.oms.oms_seed import SERVICES, TZ, ZONES, build_pricing_rules, build_sla_config

OUT = os.path.join("pipeline", "normalize-core", "src", "test", "resources", "pricing_cases.json")
SEED = 20261130
N_RANDOM = 300


def _iso(v):
    return v.isoformat() if hasattr(v, "isoformat") else v


def _row(d: dict) -> dict:
    return {k: _iso(v) for k, v in d.items()}


def build_cases() -> dict:
    rnd = random.Random(SEED)
    rules, sla = build_pricing_rules(), build_sla_config()
    sla_by = {(s["service_type_id"], s["zone_type"]): s for s in sla}
    start = datetime(2026, 7, 1, tzinfo=TZ)

    def some_time() -> datetime:
        return start + timedelta(seconds=rnd.randint(0, 200 * 86400), microseconds=rnd.choice([0, rnd.randint(0, 999_999)]))

    def ward(pid, ward_type, remote):
        return {"province_id": pid, "ward_type": ward_type, "is_remote": remote}

    zone_cases = []
    for s_type in ("PHUONG", "XA", None):
        for r_type in ("PHUONG", "XA", None):
            for r_pid in ("P01", "P79"):
                for remote in (False, True):
                    s, r = ward("P01", s_type, False), ward(r_pid, r_type, remote)
                    zone_cases.append({"sender": s, "receiver": r, "expected": pricing.zone_type(s, r)})

    boundary = datetime(2026, 10, 1, tzinfo=TZ)
    find_rule_cases = []
    for at in [boundary - timedelta(microseconds=1), boundary, start] + [some_time() for _ in range(40)]:
        svc, zone = rnd.choice(SERVICES), rnd.choice(ZONES)
        find_rule_cases.append({"service_type_id": svc, "zone_type": zone, "at": at.isoformat(),
                                "expected_version": pricing.find_rule(rules, svc, zone, at)["pricing_version"]})

    # (dịch vụ, vùng, lúc tạo, cân, D, R, C, giá trị khai, COD, chiết khấu): ví dụ trong tài liệu + biên
    created = datetime(2026, 10, 18, 9, 12, 5, tzinfo=TZ)
    edges = [
        ("EXPRESS", "INTER_PROVINCE", created, 1200, 30, 20, 15, 450_000, 450_000, 0.10),   # 59.000 (§1.2)
        ("EXPRESS", "INTER_PROVINCE", created, 2100, 30, 20, 15, 450_000, 450_000, 0.10),   # cân lại 75.000
        ("EXPRESS", "INTER_PROVINCE", created, 800, 25, 18, 10, 289_000, 289_000, 0.0),     # Shopee 55.600
        ("STANDARD", "REMOTE", created, 500, None, None, None, 2_000_000, 0, 0.0),
        ("ECONOMY", "INNER_CITY", created, 1, None, None, None, None, 0, 0.0),
        ("ECONOMY", "INNER_CITY", created, 500, 0, 10, 10, 0, 0, 0.0),                     # kích thước 0 = không có
        ("ECONOMY", "INNER_CITY", created, 501, 10, 10, 10, 1_000_000, 1, 0.05),           # đúng ngưỡng bảo hiểm
        ("SAMEDAY", "SAME_PROVINCE", created, 1000, 40, 30, 25, 1_000_001, 499_999, 0.08),
        ("NEXTDAY", "REMOTE", created, 7300, 60, 40, 40, 1_000_100, 500_050, 0.15),       # sát nửa đồng
        ("NEXTDAY", "REMOTE", created, 30000, None, 40, 40, 1_000_300, 500_150, 0.10),
        ("EXPRESS", "SAME_PROVINCE", boundary - timedelta(microseconds=1), 1500, 20, 20, 20, 3_000_000, 1_250_050, 0.10),
        ("EXPRESS", "SAME_PROVINCE", boundary, 1500, 20, 20, 20, 3_000_000, 1_250_050, 0.10),
    ]
    for _ in range(N_RANDOM):
        dims = (rnd.randint(1, 80), rnd.randint(1, 60), rnd.randint(1, 60)) if rnd.random() < 0.7 else (None,) * 3
        declared = rnd.choice([None, 0, rnd.randint(1, 900_000), rnd.randint(900_000, 20_000_000),
                               1_000_000 + 200 * rnd.randint(0, 5000) + 100])
        cod = rnd.choice([0, rnd.randint(1, 600_000), rnd.randint(1, 20_000_000), 50 * rnd.randint(1, 200_000) + 50])
        edges.append((rnd.choice(SERVICES), rnd.choice(ZONES), some_time(), rnd.randint(1, 30_000), *dims,
                      declared, cod, rnd.choice([0.0, 0.05, 0.08, 0.10, 0.15])))
    quote_cases = []
    for svc, zone, at, weight, length, width, height, declared, cod, discount in edges:
        rule = pricing.find_rule(rules, svc, zone, at)
        quote_cases.append({
            "service_type_id": svc, "zone_type": zone, "at": at.isoformat(), "weight_gram": weight,
            "length_cm": length, "width_cm": width, "height_cm": height, "declared_value_vnd": declared,
            "cod_amount_vnd": cod, "discount_pct": discount,
            "expected": pricing.quote(rule, zone, weight, length, width, height, declared, cod, discount)})

    promised_cases = []
    for svc, zone in sla_by:
        cutoff = sla_by[(svc, zone)]["cutoff_time"]
        at_cutoff = datetime.combine(created.date(), cutoff, TZ)
        for at, scale in [(at_cutoff, 1), (at_cutoff + timedelta(microseconds=1), 1), (some_time(), 1),
                          (some_time(), 2000), (some_time(), 7), (some_time(), 1.5),
                          (some_time(), round(rnd.uniform(1, 5000), 3))]:
            promised_cases.append({"service_type_id": svc, "zone_type": zone, "created_at": at.isoformat(),
                                   "time_scale": scale,
                                   "expected": pricing.promised_delivery_at(at, sla_by[(svc, zone)], scale).isoformat()})

    shipment_id_cases = [{"created_at": at.isoformat(), "seq": seq, "expected": pricing.shipment_id(at, seq)}
                         for at, seq in [(created, 1238), (some_time(), 1), (some_time(), 99_999_999)]]

    return {"rules": [_row(r) for r in rules], "sla": [_row(s) for s in sla], "zone_cases": zone_cases,
            "find_rule_cases": find_rule_cases, "quote_cases": quote_cases, "promised_cases": promised_cases,
            "shipment_id_cases": shipment_id_cases}


def main():
    cases = build_cases()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:   # mỗi ca một dòng để diff dễ đọc
        f.write("{\n")
        for i, (name, rows) in enumerate(cases.items()):
            body = ",\n".join("  " + json.dumps(r, ensure_ascii=False) for r in rows)
            f.write(f' "{name}": [\n{body}\n ]{"," if i < len(cases) - 1 else ""}\n')
        f.write("}\n")
    print(f"{OUT}: " + ", ".join(f"{k}={len(v)}" for k, v in cases.items()))


if __name__ == "__main__":
    main()
