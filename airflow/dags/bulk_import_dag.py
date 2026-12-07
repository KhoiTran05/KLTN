"""Import file đơn hàng loạt (S3): landing/bulk_orders/*.csv → job Spark `bulk-import`
→ logistics.orders.canonical / logistics.orders.dlq + báo cáo import theo file.

File đã import = file đã có báo cáo `reports/bulk_orders/<cùng đường dẫn>.json` (job ghi báo cáo sau khi
ghi Kafka xong). DAG chạy liên tục: sensor chờ tới khi có file chưa có báo cáo, rồi chạy image job
(`docker compose --profile job build bulk-import`) qua DockerOperator; trên EKS thay bằng
SparkKubernetesOperator.

Chạy lại file đã import (không sinh đơn mới, mã vận đơn giữ nguyên): Trigger DAG w/ config
`{"files": ["landing/bulk_orders/MER_x/2026-11-30/MER_x_20261130_101500.csv"]}`; lượt này bắt đầu khi
sensor của lượt đang chạy hết hạn (tối đa 5 phút).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.decorators import task
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.base import PokeReturnValue

LANDING, REPORTS = "landing/bulk_orders/", "reports/bulk_orders/"
BUCKET = os.environ.get("LAKEHOUSE_URI", "s3a://lakehouse").split("://", 1)[1].strip("/")
# biến môi trường của container Airflow chuyển sang container job
JOB_ENV = ["LAKEHOUSE_URI", "S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION",
           "KAFKA_BOOTSTRAP", "OMS_JDBC_URL", "OMS_USER", "OMS_PASSWORD", "TIME_SCALE"]


def report_key(key: str) -> str:
    """Cùng quy tắc với BulkFile.reportKey của job."""
    return REPORTS + key[len(LANDING):].removesuffix(".csv") + ".json"


def new_files() -> list[str]:
    pages = boto3.client("s3").get_paginator("list_objects_v2")

    def keys(prefix: str) -> set[str]:
        return {o["Key"] for p in pages.paginate(Bucket=BUCKET, Prefix=prefix) for o in p.get("Contents", [])}

    done = keys(REPORTS)
    return sorted(k for k in keys(LANDING) if k.endswith(".csv") and report_key(k) not in done)


with DAG(
    dag_id="bulk_import",
    description="S3 landing/bulk_orders → Spark import → canonical / DLQ + báo cáo theo file",
    start_date=datetime(2026, 11, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["s3", "import", "logistics"],
) as dag:

    # timeout ngắn: DAG chỉ có một lượt chạy cùng lúc, lượt Trigger tay phải chờ sensor đang đợi hết hạn
    @task.sensor(poke_interval=20, timeout=300, mode="reschedule", soft_fail=True)
    def wait_for_files(dag_run=None) -> PokeReturnValue:
        files = (dag_run.conf or {}).get("files") or new_files()
        return PokeReturnValue(is_done=bool(files), xcom_value=files)

    import_files = DockerOperator(
        task_id="import_files",
        image="kltn-bulk-import",
        command="{{ ti.xcom_pull(task_ids='wait_for_files') | join(' ') }}",
        environment={k: os.environ[k] for k in JOB_ENV if k in os.environ},
        network_mode=os.environ.get("COMPOSE_NETWORK", "kltn_default"),
        docker_url="unix://var/run/docker.sock",
        auto_remove="success",
        mount_tmp_dir=False,
    )

    wait_for_files() >> import_files
