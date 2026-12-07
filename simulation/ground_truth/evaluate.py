#!/usr/bin/env python3
"""Đánh giá module chuẩn hóa đơn hàng bằng nhãn ground truth (docs/data_samples.md §10).

Đọc nhãn của một lần chạy (`sim_labels/`) và đầu ra của pipeline trên Kafka (`logistics.orders.canonical`,
`logistics.orders.dlq` gồm cả DLQ của gateway), join qua `record_ref`, in bảng chỉ số (Markdown):
- DQ cứng theo fault_type và nguồn: recall, precision; khử trùng kênh kèm `duplicate_of` đúng đơn gốc;
- FEE_MISMATCH: recall theo loại lỗi cước, precision, cước tính lại bằng cước đúng của nhãn;
- chuẩn hóa địa chỉ: xã đúng / sai / không tra được theo địa giới (cũ / mới) và kiểu nhiễu.

Chỉ tính bản ghi của lần chạy: đơn tạo (file S3 upload) trong khoảng thời gian của nhãn S1 / S2 / S3,
nới thêm `--margin` giây mỗi đầu. Bản ghi lặp do chạy lại (cùng event_id / source_ref) chỉ tính một lần.

Chạy: python -m simulation.ground_truth.evaluate --run-id step6
"""
import argparse
import io
import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timedelta

ORDER_SOURCES = {"S1", "S2", "S3"}
CHANNELS = {"S1": {"OMS_WEB", "OMS_APP"}, "S2": {"PARTNER_API"}, "S3": {"BULK_UPLOAD"}}
REJECTS = ["INVALID_PHONE", "MISSING_FIELD", "NON_POSITIVE_WEIGHT", "NEGATIVE_COD", "CROSS_CHANNEL_DUPLICATE"]
FEE_FAULTS = ["STALE_PRICING_VERSION", "MISSING_REMOTE_FEE", "WRONG_INSURANCE"]
GATEWAY_CODE = {"REQUIRED": "MISSING_FIELD", "INVALID_PHONE": "INVALID_PHONE"}   # lỗi gateway `field:CODE`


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


def record_time(rec: dict) -> datetime:
    """Lúc tạo đơn: event_time của đơn chuẩn; dòng S3 bị từ chối lấy lúc upload file; DLQ khác lấy failed_at."""
    if "event_time" in rec:
        return datetime.fromisoformat(rec["event_time"])
    if rec["source_channel"] == "BULK_UPLOAD":
        return datetime.fromisoformat(rec["raw"]["uploaded_at"])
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
           f"{len(order_labels)} nhãn đơn hàng (S1 / S2 / S3)"]

    # ---- số bản ghi của lần chạy
    rows = [[ch, n, Counter(r["source_channel"] for r in rejected.values() if r["stage"] == "GATEWAY")[ch],
             Counter(r["source_channel"] for r in rejected.values() if r["stage"] != "GATEWAY")[ch]]
            for ch, n in sorted(Counter(r["source_channel"] for r in created.values()).items())]
    out += ["\n### Bản ghi của lần chạy", table(["Kênh", "order_created", "DLQ gateway", "DLQ chuẩn hóa"], rows)]

    # ---- DQ cứng + khử trùng kênh
    reject_labels = {l["record_ref"]: l for l in order_labels if l["fault_type"] in REJECTS}
    rows, dup_ok, dup_tp = [], 0, 0
    for source in ("S1", "S2", "S3"):
        for fault in REJECTS:
            labeled = [l for l in reject_labels.values() if l["source"] == source and l["fault_type"] == fault]
            predicted = {ref for ref, r in rejected.items()
                         if r["source_channel"] in CHANNELS[source] and fault in codes(r)}
            if not labeled and not predicted:
                continue
            tp = [l for l in labeled if l["record_ref"] in predicted]
            if fault == "CROSS_CHANNEL_DUPLICATE":
                dup_tp += len(tp)
                dup_ok += sum(rejected[l["record_ref"]].get("duplicate_of") == l["shipment_id"] for l in tp)
            rows.append([source, fault, len(labeled), len(predicted), len(tp), pct(len(tp), len(labeled)),
                         pct(len(tp), len(predicted))])
    clean_rejected = [ref for ref in rejected if ref not in reject_labels]
    missed = [ref for ref in reject_labels if ref not in rejected]
    out += ["\n### DQ cứng và khử trùng kênh (S2 bắt ở gateway, S3 ở module chuẩn hóa)",
            table(["Nguồn", "fault_type", "Nhãn", "Bị từ chối", "Đúng", "Recall", "Precision"], rows),
            f"\nDòng trùng có `duplicate_of` = đơn gốc của nhãn: {dup_ok}/{dup_tp}. "
            f"Bản ghi không có nhãn lỗi nhưng bị từ chối: {len(clean_rejected)}. "
            f"Bản ghi có nhãn lỗi nhưng được nhận: {len(missed)}. Đơn OMS trùng khóa (nhận, chỉ cảnh báo): "
            f"{sum(any(w.startswith('CROSS_CHANNEL_DUPLICATE') for w in r['dq_warnings']) for r in created.values())}."]

    # ---- FEE_MISMATCH (đơn S1 / S2: cước có sẵn khi tạo đơn; S3 do job import tự báo giá)
    priced = [r for r in created.values() if r["source_channel"] != "BULK_UPLOAD"]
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
        rec = by_shipment.get(l["record_ref"]) if l["source"] == "S2" else created.get(l["record_ref"])
        if rec is None:
            not_found += 1
            continue
        detail = dict(kv.split("=") for kv in l["detail"].split(";"))
        noise = "+".join(sorted(detail["noise"].split("+")))
        ward = rec["receiver"]["ward_id"]
        outcome = "đúng" if ward == l["expected_value"] else "không tra được" if ward is None else "sai"
        scheme_ok = rec["receiver"]["address_scheme"] == detail["scheme"]
        for key in [("S2 + S3", detail["scheme"], noise), (l["source"], "", ""), ("Tổng", "", "")]:
            groups[key][outcome] += 1
            groups[key]["scheme"] += scheme_ok
    rows = []
    for key in sorted(groups, key=lambda k: (k[0] != "S2 + S3", k[0] == "Tổng", k)):
        c = groups[key]
        n = c["đúng"] + c["sai"] + c["không tra được"]
        rows.append([*key, n, c["đúng"], c["sai"], c["không tra được"], pct(c["đúng"], n), pct(c["scheme"], n)])
    out += ["\n### Chuẩn hóa địa chỉ người nhận (nhãn ADDRESS_NOISE)",
            table(["Nguồn", "Địa giới", "Nhiễu", "Địa chỉ", "Xã đúng", "Xã sai", "Không tra được", "Độ chính xác",
                   "Nhận đúng địa giới"], rows),
            f"\nNhãn không tìm thấy đơn chuẩn: {not_found}. Địa chỉ mới không nhiễu không có nhãn nên không tính."]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--bucket", default=os.environ.get("LAKEHOUSE_BUCKET", "lakehouse"))
    ap.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--margin", type=float, default=60.0, help="Nới khoảng thời gian của nhãn (giây)")
    args = ap.parse_args()

    labels = load_labels(args.bucket, args.run_id)
    if not labels:
        raise SystemExit(f"Không có nhãn của run {args.run_id}")
    canonical = read_topic(args.kafka_bootstrap, "logistics.orders.canonical")
    dlq = read_topic(args.kafka_bootstrap, "logistics.orders.dlq")
    print(f"## Đánh giá chuẩn hóa đơn hàng — run `{args.run_id}`\n")
    print(evaluate(labels, canonical, dlq, args.margin))


if __name__ == "__main__":
    main()
