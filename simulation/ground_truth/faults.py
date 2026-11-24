"""Tiêm lỗi có chủ đích + ghi nhãn ground truth (docs/data_samples.md §10).

Mỗi loại lỗi có một tỉ lệ. `roll(fault)` vừa quyết định có tiêm hay không vừa đếm số đơn vị đủ điều
kiện, nên cuối lần chạy so được tỉ lệ thực tế với tỉ lệ cấu hình.
"""
from __future__ import annotations

import json
import random
import re
import unicodedata
from datetime import datetime

# Tỉ lệ mặc định, tính trên đơn vị đủ điều kiện của từng loại (cột "trên" trong summary)
DEFAULT_RATES = {
    # đơn S2 / dòng S3 — mỗi đơn chịu tối đa một lỗi bị từ chối
    "INVALID_PHONE": 0.02, "MISSING_FIELD": 0.02,
    "NON_POSITIVE_WEIGHT": 0.02, "NEGATIVE_COD": 0.02,          # chỉ S3
    "CROSS_CHANNEL_DUPLICATE": 0.03,                             # dòng S3 trùng đơn OMS của cùng shop
    "STALE_PRICING_VERSION": 0.01, "MISSING_REMOTE_FEE": 0.10, "WRONG_INSURANCE": 0.01,  # đơn S1 / S2
    "ADDRESS_NOISE": 0.15,                                       # địa chỉ người nhận S2 / S3
    # vận hành
    "LATE_EVENT": 0.03, "DUPLICATE_EVENT": 0.02,                 # trên mỗi sự kiện S4 / S5
    "STUCK": 0.01, "MISROUTE": 0.02, "INVALID_TRANSITION": 0.01,  # trên mỗi vận đơn
    "ORPHAN_EVENT": 0.01,                                        # trên mỗi đơn S1 / S2 được tạo
    "COD_SHORTFALL": 0.03,                                       # trên mỗi lần nộp tiền cuối ca
}

EXPECTED_DETECTION = {
    "INVALID_PHONE": "DQ từ chối (gateway 400 hoặc dòng import REJECTED)",
    "MISSING_FIELD": "DQ từ chối", "NON_POSITIVE_WEIGHT": "DQ từ chối", "NEGATIVE_COD": "DQ từ chối",
    "CROSS_CHANNEL_DUPLICATE": "Khử trùng theo khóa nghiệp vụ",
    "STALE_PRICING_VERSION": "FEE_MISMATCH", "MISSING_REMOTE_FEE": "FEE_MISMATCH", "WRONG_INSURANCE": "FEE_MISMATCH",
    "ADDRESS_NOISE": "Chuẩn hóa ra đúng expected_value",
    "LATE_EVENT": "Watermark / sắp xếp lại; vượt watermark → late_events",
    "DUPLICATE_EVENT": "Khử trùng theo event_id", "INVALID_TRANSITION": "invalid_transitions",
    "ORPHAN_EVENT": "ORPHAN_EVENT sau thời gian chờ", "STUCK": "Cảnh báo STUCK → LOST",
    "MISROUTE": "ABNORMAL_ROUTE", "COD_SHORTFALL": "Đối soát COD",
}

_ABBR = [("Thành phố ", "TP. "), ("Tỉnh ", ""), ("Quận ", "Q."), ("Huyện ", "H."), ("Thị xã ", "TX."),
         ("Thị trấn ", "TT."), ("Phường ", "P."), ("Xã ", "X."), ("Đặc khu ", "")]


def strip_diacritics(text: str) -> str:
    text = unicodedata.normalize("NFD", text.replace("đ", "d").replace("Đ", "D"))
    return "".join(c for c in text if not unicodedata.combining(c))


def abbreviate(text: str) -> str:
    for full, short in _ABBR:
        text = re.sub(rf"(^|, ){full}", rf"\g<1>{short}", text)
    return text


def noisy(text: str | None, kinds: list[str]) -> str | None:
    if not text:
        return text
    if "ABBREV" in kinds:
        text = abbreviate(text)
    if "NO_DIACRITICS" in kinds:
        text = strip_diacritics(text)
    return text


def bad_phone(rnd: random.Random) -> str:
    """SĐT sai độ dài hoặc sai đầu số."""
    return rnd.choice(["09" + str(rnd.randint(100, 999)), "01" + f"{rnd.randint(0, 10**8 - 1):08d}",
                       "09" + f"{rnd.randint(0, 10**9 - 1):09d}"])


class Faults:
    def __init__(self, rates: dict[str, float], rnd: random.Random, sink, run_id: str):
        self.rates, self.rnd, self.sink, self.run_id = rates, rnd, sink, run_id
        self.eligible = {f: 0 for f in rates}
        self.injected = {f: 0 for f in rates}
        self.extra = 0   # nhãn ADDRESS_NOISE cho địa chỉ cũ không bị làm nhiễu
        self._seq = 0

    def roll(self, fault: str) -> bool:
        self.eligible[fault] += 1
        return self.rnd.random() < self.rates[fault]

    def pick(self, faults: list[str]) -> str | None:
        """Tối đa một lỗi trong nhóm loại trừ nhau (vd các lỗi làm đơn bị từ chối)."""
        hit = [f for f in faults if self.roll(f)]
        return self.rnd.choice(hit) if hit else None

    def label(self, source: str, fault: str, injected_at: datetime, shipment_id=None, record_ref=None,
              detail=None, expected_value=None, injected: bool = True) -> None:
        """`injected=False`: nhãn không do tiêm lỗi (địa chỉ cũ không nhiễu, ghi để đo theo address_scheme)."""
        self._seq += 1
        self.injected[fault] += injected
        self.extra += not injected
        self.sink.write({
            "label_id": f"L-{self.run_id}-{self._seq:06d}", "run_id": self.run_id, "shipment_id": shipment_id,
            "source": source, "fault_type": fault, "injected_at": injected_at, "record_ref": record_ref,
            "detail": detail, "expected_value": None if expected_value is None else str(expected_value),
            "expected_detection": EXPECTED_DETECTION[fault],
        })

    def summary(self) -> str:
        rows = [f"{'fault_type':24s} {'nhãn':>6s} {'trên':>7s} {'thực tế':>8s} {'cấu hình':>8s}"]
        for f in self.rates:
            n, e = self.injected[f], self.eligible[f]
            rows.append(f"{f:24s} {n:6d} {e:7d} {n / e if e else 0:8.3f} {self.rates[f]:8.3f}")
        rows.append(f"+ {self.extra} nhãn ADDRESS_NOISE cho địa chỉ cũ không nhiễu; tổng {self._seq} nhãn")
        return "\n".join(rows)


def parse_rates(specs: list[str]) -> dict[str, float]:
    """`--fault-rate TYPE=RATE` (lặp được); `ALL=0` tắt mọi lỗi."""
    rates = dict(DEFAULT_RATES)
    for spec in specs or []:
        name, value = spec.split("=")
        for f in (rates if name == "ALL" else [name]):
            if f not in DEFAULT_RATES:
                raise SystemExit(f"fault_type không hợp lệ: {f}")
            rates[f] = float(value)
    return rates


class S3LabelSink:
    """Ghi nhãn Parquet lên MinIO / S3: sim_labels/date=YYYY-MM-DD/labels-<run_id>-<seq>.parquet."""

    def __init__(self, bucket: str, run_id: str, batch: int = 1000):
        import boto3
        self.s3, self.bucket, self.run_id, self.batch = boto3.client("s3"), bucket, run_id, batch
        self.rows, self.files = [], 0

    def write(self, row: dict) -> None:
        self.rows.append(row)
        if len(self.rows) >= self.batch:
            self.flush()

    def flush(self) -> None:
        if not self.rows:
            return
        import io
        import pyarrow as pa
        import pyarrow.parquet as pq
        cols = list(self.rows[0])
        schema = pa.schema([(c, pa.timestamp("us", tz="+07:00") if c == "injected_at" else pa.string()) for c in cols])
        table = pa.Table.from_pylist(self.rows, schema=schema)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        self.files += 1
        key = f"sim_labels/date={datetime.now():%Y-%m-%d}/labels-{self.run_id}-{self.files:04d}.parquet"
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=buf.getvalue())
        self.rows = []

    def close(self) -> None:
        self.flush()


class StdoutLabelSink:
    def write(self, row: dict) -> None:
        print(f"label\t{json.dumps(row, ensure_ascii=False, default=str)}")

    def close(self) -> None:
        pass


class MemoryLabelSink:
    """Dùng trong test."""

    def __init__(self):
        self.rows = []

    def write(self, row: dict) -> None:
        self.rows.append(row)

    def close(self) -> None:
        pass
