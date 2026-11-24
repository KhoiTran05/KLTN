from __future__ import annotations

import itertools
import json
from datetime import datetime

from simulation.oms.pricing import shipment_id


class OmsChannel:
    """Đóng vai ứng dụng OMS: INSERT / UPDATE bảng `orders`."""

    def __init__(self, dsn: str):
        import psycopg
        self.conn = psycopg.connect(dsn, autocommit=True)

    def next_shipment_id(self, created_at: datetime) -> str:
        return shipment_id(created_at, self.conn.execute("SELECT nextval('shipment_seq')").fetchone()[0])

    def insert_order(self, order: dict) -> None:
        cols = list(order)
        self.conn.execute(f"INSERT INTO orders ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                          [order[c] for c in cols])

    def update_order(self, sid: str, fields: dict) -> None:
        sets = ", ".join(f"{c} = %s" for c in fields)
        self.conn.execute(f"UPDATE orders SET {sets} WHERE shipment_id = %s", [*fields.values(), sid])

    def close(self) -> None:
        self.conn.close()


class PartnerChannel:
    """Đóng vai sàn TMĐT: POST đơn lên partner gateway."""

    def __init__(self, gateway_url: str, time_scale: float):
        import httpx
        self.client = httpx.Client(base_url=gateway_url, headers={"X-Sim-Time-Scale": str(time_scale)}, timeout=30)

    def post_order(self, partner: str, payload: dict, headers: dict, expect_reject: bool = False) -> dict:
        return self.client.post(f"/v1/partners/{partner}/orders", json=payload, headers=headers).json()

    def close(self) -> None:
        self.client.close()


class StdoutPartnerChannel:
    """Dry-run: in payload thay vì gọi gateway. Không có gateway để kiểm tra nên dựa vào
    `expect_reject` (request bộ sinh cố ý làm sai) để trả kết quả giống gateway."""

    def __init__(self):
        self._seq = itertools.count(1)

    def post_order(self, partner: str, payload: dict, headers: dict, expect_reject: bool = False) -> dict:
        print(f"partner.{partner}\t{json.dumps(headers)}\t{json.dumps(payload, ensure_ascii=False)}")
        if expect_reject:
            return {"status": "REJECTED", "request_id": f"req_dry{next(self._seq):05d}"}
        return {"status": "ACCEPTED", "tracking_number": shipment_id(datetime.now(), 50_000_000 + next(self._seq))}

    def close(self) -> None:
        pass


class KafkaChannel:
    """Sự kiện vận hành S4 / S5 / S7 vào thẳng Kafka (JSON)."""

    def __init__(self, bootstrap: str):
        from kafka import KafkaProducer
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode() if k else None,
            linger_ms=10, batch_size=65536, acks=1, retries=3)

    def send(self, topic: str, key: str, value: dict) -> None:
        self.producer.send(topic, key=key, value=value)

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()


class StdoutKafkaChannel:
    def send(self, topic: str, key: str, value: dict) -> None:
        print(f"{topic}\t{key}\t{json.dumps(value, ensure_ascii=False)}")

    def close(self) -> None:
        pass


class BulkChannel:
    """Đóng vai cổng upload file của shop: ghi file CSV vào `landing/` trên MinIO / S3.

    Endpoint và khóa lấy từ biến môi trường của boto3 (AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, ...).
    """

    def __init__(self, bucket: str):
        import boto3
        self.s3, self.bucket = boto3.client("s3"), bucket

    def put_file(self, key: str, body: str) -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body.encode("utf-8"),
                           ContentType="text/csv; charset=utf-8")

    def close(self) -> None:
        pass


class StdoutBulkChannel:
    """Dry-run: in đường dẫn và nội dung file thay vì ghi MinIO."""

    def put_file(self, key: str, body: str) -> None:
        print(f"bulk\t{key}\n{body}")

    def close(self) -> None:
        pass


class StdoutOmsChannel:
    """Dry-run: in câu lệnh thay vì ghi Postgres; sequence giả lập bằng bộ đếm."""

    def __init__(self):
        self._seq = itertools.count(1)

    def next_shipment_id(self, created_at: datetime) -> str:
        return shipment_id(created_at, next(self._seq))

    def insert_order(self, order: dict) -> None:
        print(f"oms.INSERT\t{json.dumps(order, ensure_ascii=False, default=str)}")

    def update_order(self, sid: str, fields: dict) -> None:
        print(f"oms.UPDATE\t{sid}\t{json.dumps(fields, ensure_ascii=False, default=str)}")

    def close(self) -> None:
        pass
