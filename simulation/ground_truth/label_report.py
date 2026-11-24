#!/usr/bin/env python3
"""Đếm nhãn ground truth trên MinIO / S3 theo (source, fault_type), để đối chiếu với summary của bộ sinh.

Chạy: python -m simulation.ground_truth.label_report [--run-id RUN_ID]
"""
import argparse
import io
import os
from collections import Counter


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default=os.environ.get("LAKEHOUSE_BUCKET", "lakehouse"))
    ap.add_argument("--run-id", help="Chỉ đếm nhãn của một lần chạy")
    args = ap.parse_args()

    import boto3
    import pyarrow.parquet as pq
    s3 = boto3.client("s3")
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix="sim_labels/")
            for o in page.get("Contents", []) if not args.run_id or f"labels-{args.run_id}-" in o["Key"]]
    counts = Counter()
    for key in keys:
        table = pq.read_table(io.BytesIO(s3.get_object(Bucket=args.bucket, Key=key)["Body"].read()))
        counts.update(zip(table.column("source").to_pylist(), table.column("fault_type").to_pylist()))
    print(f"{len(keys)} file, {sum(counts.values())} nhãn")
    for (source, fault), n in sorted(counts.items()):
        print(f"  {source:3s} {fault:24s} {n:6d}")


if __name__ == "__main__":
    main()
