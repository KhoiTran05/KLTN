"""Xuất ca kiểm thử chuẩn hóa địa chỉ cho bản Java (pipeline/normalize-core).

Địa chỉ người nhận lấy từ chính bộ sinh (đơn Partner API và dòng file S3), mỗi ca kèm:
- đáp án đúng (`expected_ward_id`, `scheme` cũ / mới, loại nhiễu) để đo độ chính xác,
- kết quả của `AddressLookup.resolve` bản Python (`python_*`) để kiểm bản Java chép đúng logic cũ.

Tỉ lệ nhiễu đặt 50% (mặc định của bộ sinh là 15%) để mỗi loại nhiễu có đủ mẫu; các lỗi khác tắt.

    python -m simulation.reference.export_address_cases
"""
from __future__ import annotations

import json
import os
import random
from collections import Counter
from datetime import datetime, timedelta

from simulation.generator.event_generator import TZ, Refs, plan_bulk_file, plan_partner_order
from simulation.ground_truth.faults import Faults, MemoryLabelSink, parse_rates
from simulation.reference.address_lookup import AddressLookup

OUT = os.path.join("pipeline", "normalize-core", "src", "test", "resources", "address_cases.json")
SEED = 20261201
N_PARTNER = 1000
N_BULK_ROWS = 1000
LEGACY_PCT = 0.3


def _label_detail(detail: str | None) -> tuple[str, str]:
    """`scheme=LEGACY;noise=ABBREV+NO_DIACRITICS` → ("LEGACY", "ABBREV+NO_DIACRITICS"); không nhãn = mới, không nhiễu."""
    if detail is None:
        return "2025", "NONE"
    scheme, noise = (part.split("=")[1] for part in detail.split(";"))
    return scheme, "+".join(sorted(noise.split("+")))   # bộ sinh ghi loại nhiễu theo thứ tự ngẫu nhiên


def build_cases() -> list[dict]:
    rnd = random.Random(SEED)
    refs = Refs(rnd)
    sink = MemoryLabelSink()
    faults = Faults(parse_rates(["ALL=0", "ADDRESS_NOISE=0.5"]), rnd, sink, "addr")
    lookup = AddressLookup()
    now = datetime(2026, 10, 18, 9, 0, tzinfo=TZ)
    cases = []

    def add(source, province, district, ward, free_text, expected, detail):
        scheme, noise = _label_detail(detail)
        pid, wid = lookup.resolve(province, district or None, ward or None)
        cases.append({"source": source, "province": province, "district": district or None, "ward": ward or None,
                      "free_text": free_text, "expected_ward_id": expected, "scheme": scheme, "noise": noise,
                      "python_province_id": pid, "python_ward_id": wid})

    for _ in range(N_PARTNER):
        o = plan_partner_order(refs, rnd, now, LEGACY_PCT, faults)
        p = o["payload"]
        if o["partner"] == "shopee":
            r = p["recipient"]
            add("S2", r["city"], r["district"], r["ward"], r["full_address"], o["expected_ward"], o["address"])
        else:
            a = p["receiver"]["address"]
            add("S2", a["province"], a["district"], a["ward"], a["line1"], o["expected_ward"], o["address"])

    while sum(c["source"] == "S3" for c in cases) < N_BULK_ROWS:
        # mỗi file một mốc giờ riêng và chỉ giữ nhãn của file đó: cùng shop + cùng giây thì trùng đường dẫn
        now += timedelta(seconds=1)
        sink.rows.clear()
        key, rows, wards = plan_bulk_file(refs, rnd, now, LEGACY_PCT, faults)
        details = {lb["record_ref"]: lb["detail"] for lb in sink.rows if lb["fault_type"] == "ADDRESS_NOISE"}
        for row, ward_id in zip(rows, wards):
            add("S3", row["Tỉnh/Thành phố"], row["Quận/Huyện"], row["Phường/Xã"], row["Địa chỉ người nhận"],
                ward_id, details.get(f"{key}#row={row['STT']}"))
    return cases


def main():
    cases = build_cases()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write("[\n" + ",\n".join(" " + json.dumps(c, ensure_ascii=False) for c in cases) + "\n]\n")
    # mốc: độ chính xác của bản Python hiện tại theo nguồn / dạng địa chỉ / loại nhiễu
    total, right = Counter(), Counter()
    for c in cases:
        g = (c["source"], c["scheme"], c["noise"])
        total[g] += 1
        right[g] += c["python_ward_id"] == c["expected_ward_id"]
    print(f"{OUT}: {len(cases)} ca")
    for g in sorted(total):
        print(f"  {'/'.join(g):40s} {right[g]:5d}/{total[g]:<5d} {right[g] / total[g]:6.1%}")
    print(f"  {'TỔNG':40s} {sum(right.values()):5d}/{len(cases):<5d} {sum(right.values()) / len(cases):6.1%}")


if __name__ == "__main__":
    main()
