-- Bảng của pipeline (không thuộc OMS, không nằm trong publication CDC).
-- Volume pg-data đã có từ trước thì file này không tự chạy:
--   docker compose -f docker/docker-compose.yml exec -T postgres psql -U oms -d oms < docker/postgres/init/02_pipeline.sql
CREATE SCHEMA IF NOT EXISTS pipeline;

-- Sổ đơn đã nhận theo khóa nghiệp vụ, dùng chung cho normalizer (Kafka Streams) và job import S3
-- để bắt CROSS_CHANNEL_DUPLICATE. Ai ghi được khóa trước thì giữ khóa.
CREATE TABLE IF NOT EXISTS pipeline.order_registry (
    merchant_id         VARCHAR(16) NOT NULL,
    merchant_order_ref  VARCHAR(64) NOT NULL,
    shipment_id         VARCHAR(20) NOT NULL,
    source_channel      VARCHAR(16) NOT NULL,   -- OMS_WEB / OMS_APP / PARTNER_API / BULK_UPLOAD
    source_ref          TEXT NOT NULL,          -- bản ghi giữ khóa (nhận ra khi xử lý lại chính nó)
    registered_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, merchant_order_ref)
);
