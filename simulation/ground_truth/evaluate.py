#!/usr/bin/env python3
"""Đánh giá module chuẩn hóa đơn hàng và giám sát vận hành bằng nhãn ground truth (docs/data_samples.md §10).

Đọc nhãn của một lần chạy (`sim_labels/`) và đầu ra của pipeline, join qua `record_ref`, in bảng chỉ số (Markdown).
Chuẩn hóa, từ Kafka (`logistics.orders.canonical`, `logistics.orders.dlq` gồm cả DLQ của gateway):
- DQ cứng theo fault_type và nguồn: recall, precision;
- FEE_MISMATCH: recall theo loại lỗi cước, precision, cước tính lại bằng cước đúng của nhãn;
- chuẩn hóa địa chỉ: xã đúng / sai / không tra được theo địa giới (cũ / mới) và kiểu nhiễu.
Vận hành, từ ClickHouse (`anomaly_alerts`, `rejected_events` do Spark streaming ghi):
- recall, precision, độ trễ phát hiện theo fault_type.

Chỉ tính bản ghi của lần chạy: đơn tạo trong khoảng thời gian của nhãn S1 / S2 (vận hành: sự kiện xảy ra trong
khoảng thời gian của mọi nhãn), nới thêm `--margin` giây mỗi đầu. Bản ghi lặp do chạy lại (cùng event_id /
source_ref) chỉ tính một lần.

Chạy: python -m simulation.ground_truth.evaluate --run-id step6
"""
import argparse
import io
import json
import os
import re
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timedelta

ORDER_SOURCES = {"S1", "S2"}
CHANNELS = {"S1": {"OMS_WEB", "OMS_APP"}, "S2": {"PARTNER_API"}}
REJECTS = ["INVALID_PHONE", "MISSING_FIELD"]
FEE_FAULTS = ["STALE_PRICING_VERSION", "MISSING_REMOTE_FEE", "WRONG_INSURANCE"]
GATEWAY_CODE = {"REQUIRED": "MISSING_FIELD", "INVALID_PHONE": "INVALID_PHONE"}   # lỗi gateway `field:CODE`
DETECTED_AS = {   # lỗi vận hành → anomaly_type / reason trong ClickHouse
    "STUCK": "STUCK", "MISROUTE": "ABNORMAL_ROUTE", "ORPHAN_EVENT": "ORPHAN_EVENT", "COD_SHORTFALL": "COD_SHORTFALL",
    "INVALID_TRANSITION": "INVALID_TRANSITION", "DUPLICATE_EVENT": "DUPLICATE_EVENT", "LATE_EVENT": "LATE_EVENT",
}


def load_labels(bucket: str, run_id: str) -> list[dict]:
    import boto3
    import pyarrow.parquet as pq
    s3 = boto3.client("s3")
    rows = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="sim_labels/"):
        for o in page.get("Contents", []):
            if f"labels-{run_id}-" in o["Key"]:
                body = s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read()
                rows += pq.read_table(io.BytesIO(body)).to_pylist()
    return rows


def read_topic(bootstrap: str, topic: str) -> list[dict]:
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap, group_id=None, auto_offset_reset="earliest",
                             enable_auto_commit=False, consumer_timeout_ms=10_000, isolation_level="read_committed",
                             value_deserializer=json.loads)
    records = [m.value for m in consumer]
    consumer.close()
    return records


def clickhouse(host: str, password: str, sql: str) -> list[dict]:
    req = urllib.request.Request(f"http://{host}:8123/?default_format=JSONEachRow", data=sql.encode(),
                                 headers={"X-ClickHouse-User": "admin", "X-ClickHouse-Key": password})
    with urllib.request.urlopen(req) as resp:
        return [json.loads(line) for line in resp]


def load_detected(host: str, password: str, labels: list[dict], margin: float) -> list[dict]:
    """Cảnh báo / sự kiện bị loại của lần chạy: bản ghi gây ra nó (record_ref) xảy ra trong khoảng thời gian của nhãn."""
    lo = min(l["injected_at"] for l in labels).timestamp() - margin
    hi = max(l["injected_at"] for l in labels).timestamp() + margin
    return clickhouse(host, password, f"""
        SELECT kind, ref, any(shipment_id) AS shipment_id, toUnixTimestamp64Milli(min(detected_at)) / 1000 AS detected
        FROM (SELECT anomaly_type AS kind, record_ref AS ref, shipment_id, detected_at FROM logistics.anomaly_alerts
              UNION ALL
              SELECT reason, event_id, shipment_id, detected_at FROM logistics.rejected_events)
        WHERE ref IN (SELECT event_id FROM logistics.shipment_events
                      WHERE event_time BETWEEN toDateTime64({lo}, 3) AND toDateTime64({hi}, 3)
                      UNION ALL
                      SELECT remit_id FROM logistics.cod_remittances
                      WHERE event_time BETWEEN toDateTime64({lo}, 3) AND toDateTime64({hi}, 3))
        GROUP BY kind, ref""")


def record_time(rec: dict) -> datetime:
    """Lúc tạo đơn: event_time của đơn chuẩn; bản ghi DLQ lấy failed_at."""
    if "event_time" in rec:
        return datetime.fromisoformat(rec["event_time"])
    return datetime.fromisoformat(rec["failed_at"])


def codes(dlq: dict) -> set[str]:
    if dlq["stage"] == "GATEWAY":
        return {GATEWAY_CODE.get(e.split(":")[-1], e) for e in dlq["errors"]}
    return set(dlq["errors"])


def pct(a: int, b: int) -> str:
    return f"{100 * a / b:.1f}%" if b else "—"


def table(header: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def evaluate(labels: list[dict], canonical: list[dict], dlq: list[dict], margin: float) -> str:
    order_labels = [l for l in labels if l["source"] in ORDER_SOURCES]
    lo = min(l["injected_at"] for l in order_labels) - timedelta(seconds=margin)
    hi = max(l["injected_at"] for l in order_labels) + timedelta(seconds=margin)

    created, rejected = {}, {}   # source_ref → bản ghi (bản đầu tiên nếu bị ghi lặp)
    for rec in canonical:
        if rec.get("event_type") == "order_created" and lo <= record_time(rec) <= hi:
            created.setdefault(rec["source_ref"], rec)
    for rec in dlq:
        if lo <= record_time(rec) <= hi:
            rejected.setdefault(rec["source_ref"], rec)
    by_shipment = {r["shipment_id"]: r for r in created.values()}
    out = [f"Khoảng thời gian: {lo:%Y-%m-%d %H:%M:%S} → {hi:%H:%M:%S}; {len(labels)} nhãn, "
           f"{len(order_labels)} nhãn đơn hàng (S1 / S2)"]

    # ---- số bản ghi của lần chạy
    rows = [[ch, n, Counter(r["source_channel"] for r in rejected.values() if r["stage"] == "GATEWAY")[ch],
             Counter(r["source_channel"] for r in rejected.values() if r["stage"] != "GATEWAY")[ch]]
            for ch, n in sorted(Counter(r["source_channel"] for r in created.values()).items())]
    out += ["\n### Bản ghi của lần chạy", table(["Kênh", "order_created", "DLQ gateway", "DLQ chuẩn hóa"], rows)]

    # ---- DQ cứng
    reject_labels = {l["record_ref"]: l for l in order_labels if l["fault_type"] in REJECTS}
    rows = []
    for source in ("S1", "S2"):
        for fault in REJECTS:
            labeled = [l for l in reject_labels.values() if l["source"] == source and l["fault_type"] == fault]
            predicted = {ref for ref, r in rejected.items()
                         if r["source_channel"] in CHANNELS[source] and fault in codes(r)}
            if not labeled and not predicted:
                continue
            tp = [l for l in labeled if l["record_ref"] in predicted]
            rows.append([source, fault, len(labeled), len(predicted), len(tp), pct(len(tp), len(labeled)),
                         pct(len(tp), len(predicted))])
    clean_rejected = [ref for ref in rejected if ref not in reject_labels]
    missed = [ref for ref in reject_labels if ref not in rejected]
    out += ["\n### DQ cứng (S2 bắt ở gateway)",
            table(["Nguồn", "fault_type", "Nhãn", "Bị từ chối", "Đúng", "Recall", "Precision"], rows),
            f"\nBản ghi không có nhãn lỗi nhưng bị từ chối: {len(clean_rejected)}. "
            f"Bản ghi có nhãn lỗi nhưng được nhận: {len(missed)}. Đơn OMS trùng khóa (nhận, chỉ cảnh báo): "
            f"{sum(any(w.startswith('CROSS_CHANNEL_DUPLICATE') for w in r['dq_warnings']) for r in created.values())}."]

    # ---- FEE_MISMATCH (đơn S1 / S2: cước có sẵn khi tạo đơn)
    priced = list(created.values())
    flagged = {r["shipment_id"] for r in priced if "FEE_MISMATCH" in r["dq_flags"]}
    fee_labels = [l for l in order_labels if l["fault_type"] in FEE_FAULTS]
    rows = []
    for fault in FEE_FAULTS:
        ls = [l for l in fee_labels if l["fault_type"] == fault]
        absent = sum(l["shipment_id"] not in by_shipment for l in ls)   # đơn bị DLQ vì lỗi khác
        tp = [l for l in ls if l["shipment_id"] in flagged]
        fee_ok = sum(str(by_shipment[l["shipment_id"]]["fee_check"]["expected_total_fee_vnd"]) == l["expected_value"]
                     for l in tp)
        rows.append([fault, len(ls), absent, len(tp), pct(len(tp), len(ls) - absent), f"{fee_ok}/{len(tp)}"])
    fee_tp = sum(l["shipment_id"] in flagged for l in fee_labels)
    fee_in = sum(l["shipment_id"] in by_shipment for l in fee_labels)
    out += ["\n### FEE_MISMATCH (đơn S1 / S2)",
            table(["Lỗi cước tiêm", "Nhãn", "Không vào canonical", "Gắn cờ", "Recall", "Cước tính lại = cước đúng"],
                  rows),
            f"\nTổng: {len(priced)} đơn, {len(flagged)} đơn gắn cờ, {fee_tp} đúng nhãn → precision "
            f"{pct(fee_tp, len(flagged))}, recall {pct(fee_tp, fee_in)} trên {fee_in} đơn có nhãn vào canonical "
            f"({pct(fee_tp, len(fee_labels))} trên mọi nhãn)."]

    # ---- địa chỉ
    groups = defaultdict(Counter)
    not_found = 0
    for l in order_labels:
        if l["fault_type"] != "ADDRESS_NOISE":
            continue
        rec = by_shipment.get(l["record_ref"])
        if rec is None:
            not_found += 1
            continue
        detail = dict(kv.split("=") for kv in l["detail"].split(";"))
        noise = "+".join(sorted(detail["noise"].split("+")))
        ward = rec["receiver"]["ward_id"]
        outcome = "đúng" if ward == l["expected_value"] else "không tra được" if ward is None else "sai"
        scheme_ok = rec["receiver"]["address_scheme"] == detail["scheme"]
        for key in [("S2", detail["scheme"], noise), ("Tổng", "", "")]:
            groups[key][outcome] += 1
            groups[key]["scheme"] += scheme_ok
    rows = []
    for key in sorted(groups, key=lambda k: (k[0] == "Tổng", k)):
        c = groups[key]
        n = c["đúng"] + c["sai"] + c["không tra được"]
        rows.append([*key, n, c["đúng"], c["sai"], c["không tra được"], pct(c["đúng"], n), pct(c["scheme"], n)])
    out += ["\n### Chuẩn hóa địa chỉ người nhận (nhãn ADDRESS_NOISE)",
            table(["Nguồn", "Địa giới", "Nhiễu", "Địa chỉ", "Xã đúng", "Xã sai", "Không tra được", "Độ chính xác",
                   "Nhận đúng địa giới"], rows),
            f"\nNhãn không tìm thấy đơn chuẩn: {not_found}. Địa chỉ mới không nhiễu không có nhãn nên không tính."]
    return "\n".join(out)


def late_seconds(label: dict) -> float:
    """Độ trễ đã tiêm của nhãn LATE_EVENT (giây thật), ghi trong `detail`."""
    return float(re.search(r"trễ ([\d.]+) giây", label["detail"]).group(1))


def evaluate_operations(labels: list[dict], detected: list[dict], watermark: float) -> str:
    """`detected`: {kind, ref, shipment_id, detected} như `load_detected` trả về."""
    by_kind = defaultdict(dict)
    for d in detected:
        by_kind[d["kind"]][d["ref"]] = d
    late = [l for l in labels if l["fault_type"] == "LATE_EVENT"]
    beyond = {l["shipment_id"] for l in late if late_seconds(l) > watermark}   # vận đơn có sự kiện trễ quá watermark
    rows = []
    for fault, kind in DETECTED_AS.items():
        all_refs = {l["record_ref"] for l in labels if l["fault_type"] == fault}
        # LATE_EVENT trễ trong watermark được sắp xếp lại, không phải phát hiện: recall chỉ tính nhãn trễ quá watermark
        wanted = [l for l in labels if l["fault_type"] == fault
                  and (fault != "LATE_EVENT" or late_seconds(l) > watermark)]
        found = by_kind[kind]
        tp = [l for l in wanted if l["record_ref"] in found]
        wrong = [d for ref, d in found.items() if ref not in all_refs]
        # tính từ lúc lỗi xảy ra; LATE_EVENT tính từ lúc sự kiện đến nơi
        delays = sorted(found[l["record_ref"]]["detected"] - l["injected_at"].timestamp()
                        - (late_seconds(l) if fault == "LATE_EVENT" else 0) for l in tp)
        rows.append([fault, len(wanted), len(found), len(tp), pct(len(tp), len(wanted)),
                     pct(len(found) - len(wrong), len(found)), len(wrong),
                     sum(d["shipment_id"] in beyond for d in wrong),
                     *(f"{delays[round(q * (len(delays) - 1))]:.1f}" if delays else "—" for q in (0.5, 0.95))])
    return "\n".join([
        table(["fault_type", "Nhãn", "Phát hiện", "Đúng", "Recall", "Precision", "Báo sai",
               "Báo sai do sự kiện trễ", "Trễ p50 (s)", "Trễ p95 (s)"], rows),
        f"\nLATE_EVENT: {len(late)} nhãn, chỉ tính recall trên nhãn trễ quá watermark ({watermark:.0f} s). "
        f"\"Báo sai do sự kiện trễ\": vận đơn có nhãn LATE_EVENT trễ quá watermark. "
        f"Độ trễ là giây thật, tính từ lúc lỗi xảy ra (LATE_EVENT: từ lúc sự kiện đến nơi)."])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--bucket", default=os.environ.get("LAKEHOUSE_BUCKET", "lakehouse"))
    ap.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--clickhouse-host", default=os.environ.get("CLICKHOUSE_HOST", "localhost"))
    ap.add_argument("--clickhouse-password", default=os.environ.get("CLICKHOUSE_PASSWORD", "admin"))
    ap.add_argument("--margin", type=float, default=60.0, help="Nới khoảng thời gian của nhãn (giây)")
    ap.add_argument("--watermark", type=float, default=60.0, help="WM_STATE_S của Spark streaming (giây)")
    args = ap.parse_args()

    labels = load_labels(args.bucket, args.run_id)
    if not labels:
        raise SystemExit(f"Không có nhãn của run {args.run_id}")
    canonical = read_topic(args.kafka_bootstrap, "logistics.orders.canonical")
    dlq = read_topic(args.kafka_bootstrap, "logistics.orders.dlq")
    print(f"## Đánh giá chuẩn hóa đơn hàng — run `{args.run_id}`\n")
    print(evaluate(labels, canonical, dlq, args.margin))
    detected = load_detected(args.clickhouse_host, args.clickhouse_password, labels, args.margin)
    print(f"\n## Đánh giá giám sát vận hành — run `{args.run_id}`\n")
    print(evaluate_operations(labels, detected, args.watermark))


if __name__ == "__main__":
    main()
