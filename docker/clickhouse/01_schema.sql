-- Serving layer ClickHouse: bảng ghi từ Spark streaming (pipeline/streaming).
-- Chạy lại được (IF NOT EXISTS) — service clickhouse-init.
-- Cột thời gian ghi rõ múi giờ Asia/Ho_Chi_Minh để không phụ thuộc cấu hình server.

CREATE DATABASE IF NOT EXISTS logistics;

-- ============================== KPI THEO CỬA SỔ ==============================
-- SummingMergeTree: mỗi micro-batch ghi kết quả từng phần của cửa sổ, engine cộng dồn
-- → truy vấn luôn phải SUM / GROUP BY, không đọc dòng thô.

-- Doanh thu cước theo cơ sở phát sinh (S7) + COD thu theo bưu cục phát (S5 delivered)
CREATE TABLE IF NOT EXISTS logistics.kpi_financial (
  window_start        DateTime('Asia/Ho_Chi_Minh'),
  window_end          DateTime('Asia/Ho_Chi_Minh'),
  facility_id         String,
  total_revenue_vnd   Int64,    -- fee_confirmed.total_fee_vnd / fee_adjusted.new_total_fee_vnd + return_fee_charged.return_fee_vnd
  fee_adjustment_vnd  Int64,    -- fee_adjusted.adjustment_vnd (cước chốt − cước dự kiến)
  return_fee_vnd      Int64,    -- return_fee_charged.return_fee_vnd
  total_cod_vnd       Int64,    -- delivered.cod_collected_vnd
  cod_delivered_count UInt64,   -- số delivered có cod_collected_vnd > 0
  ingested_at         DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end, facility_id);

-- Sản lượng đơn theo bưu cục nhận (order_created trên canonical)
CREATE TABLE IF NOT EXISTS logistics.kpi_order_volume_facility (
  window_start       DateTime('Asia/Ho_Chi_Minh'),
  window_end         DateTime('Asia/Ho_Chi_Minh'),
  pickup_facility_id String,
  order_count        UInt64,
  ingested_at        DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end, pickup_facility_id);

-- Sản lượng đơn theo kênh / đối tác / dịch vụ. partner_id rỗng = đơn không qua đối tác (OMS)
CREATE TABLE IF NOT EXISTS logistics.kpi_order_volume_partner_service (
  window_start    DateTime('Asia/Ho_Chi_Minh'),
  window_end      DateTime('Asia/Ho_Chi_Minh'),
  source_channel  String,
  partner_id      String,
  service_type_id String,
  order_count     UInt64,
  ingested_at     DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end, source_channel, partner_id, service_type_id);

-- Luồng vào / ra cơ sở (S4) + giao thất bại (S5): hai luồng cùng ghi, engine cộng
CREATE TABLE IF NOT EXISTS logistics.kpi_facility_flow (
  window_start           DateTime('Asia/Ho_Chi_Minh'),
  window_end             DateTime('Asia/Ho_Chi_Minh'),
  facility_id            String,
  inbound_count          UInt64,
  outbound_count         UInt64,
  failed_delivery_count  UInt64,
  out_for_delivery_count UInt64,
  ingested_at            DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end, facility_id);

-- Lý do giao thất bại (S5 failed_delivery)
CREATE TABLE IF NOT EXISTS logistics.kpi_failure_reason (
  window_start          DateTime('Asia/Ho_Chi_Minh'),
  window_end            DateTime('Asia/Ho_Chi_Minh'),
  failure_reason_code   String,
  failed_delivery_count UInt64,
  ingested_at           DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end, failure_reason_code);

-- Hoàn hàng (S4 returned_to_sender). Tỷ lệ hoàn = returned / sản lượng đơn
CREATE TABLE IF NOT EXISTS logistics.kpi_returns (
  window_start   DateTime('Asia/Ho_Chi_Minh'),
  window_end     DateTime('Asia/Ho_Chi_Minh'),
  returned_count UInt64,
  ingested_at    DateTime('Asia/Ho_Chi_Minh')
) ENGINE = SummingMergeTree
ORDER BY (window_start, window_end);

-- ============================== BẢNG CHI TIẾT ==============================
-- ReplacingMergeTree theo khóa tự nhiên: replay / ghi lại cùng bản ghi không nhân đôi (đọc chính xác dùng FINAL).
-- ingested_at = lúc ClickHouse nhận dòng → độ trễ end-to-end = ingested_at − processing_time.

-- Đơn đã chuẩn hóa: một dòng / order_created (canonical)
CREATE TABLE IF NOT EXISTS logistics.orders (
  shipment_id             String,
  created_at              DateTime64(3, 'Asia/Ho_Chi_Minh'),   -- event_time của order_created
  processing_time         DateTime64(3, 'Asia/Ho_Chi_Minh'),
  source_channel          String,                              -- OMS_WEB / OMS_APP / PARTNER_API
  merchant_id             String,
  partner_id              String,                              -- rỗng: đơn không qua đối tác
  service_type_id         String,
  zone_type               String,
  sender_province_id      String,
  receiver_province_id    String,
  receiver_ward_id        String,                              -- rỗng: WARD_UNRESOLVED
  receiver_address_scheme String,                              -- 2025 / LEGACY
  pickup_facility_id      String,
  delivery_facility_id    String,
  charged_weight_gram     UInt32,
  declared_value_vnd      Int64,
  cod_amount_vnd          Int64,
  fee_payer               String,
  pricing_version         String,
  total_fee_vnd           Int64,                               -- cước dự kiến (quote.total_fee_vnd)
  fee_check_status        String,                              -- MATCH / MISMATCH
  fee_delta_vnd           Int64,
  promised_delivery_at    DateTime64(3, 'Asia/Ho_Chi_Minh'),
  dq_flags                Array(String),
  dq_warnings             Array(String),
  ingested_at             DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY shipment_id;

-- Bản ghi đơn bị từ chối (logistics.orders.dlq, gồm DLQ của gateway)
CREATE TABLE IF NOT EXISTS logistics.order_rejects (
  dlq_id         String,
  failed_at      DateTime64(3, 'Asia/Ho_Chi_Minh'),
  source_channel String,
  stage          String,          -- GATEWAY / STANDARDIZATION
  errors         Array(String),
  source_ref     String,
  duplicate_of   String,          -- mã vận đơn gốc khi lỗi CROSS_CHANNEL_DUPLICATE
  ingested_at    DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY dlq_id;

-- Hành trình vận đơn: mọi sự kiện có shipment_id (canonical, S4, S5, S7). Sự kiện gửi lại cùng
-- event_id gộp còn một dòng khi merge.
CREATE TABLE IF NOT EXISTS logistics.shipment_events (
  shipment_id     String,
  event_time      DateTime64(3, 'Asia/Ho_Chi_Minh'),
  event_id        String,
  event_type      String,
  processing_time DateTime64(3, 'Asia/Ho_Chi_Minh'),
  source          String,         -- source_system (PDA / SHIPPER_APP / FINANCE) hoặc source_channel của canonical
  facility_id     String,
  payload         String,         -- bản ghi gốc (JSON)
  ingested_at     DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (shipment_id, event_time, event_id);

-- Phiếu nộp tiền cuối ca của shipper (S5 cod_remitted)
CREATE TABLE IF NOT EXISTS logistics.cod_remittances (
  remit_id           String,
  event_time         DateTime64(3, 'Asia/Ho_Chi_Minh'),
  shipper_id         String,
  facility_id        String,
  shipment_count     UInt32,
  expected_total_vnd Int64,
  remitted_total_vnd Int64,
  shortfall_vnd      Int64 MATERIALIZED expected_total_vnd - remitted_total_vnd,   -- > 0: nộp thiếu
  ingested_at        DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY remit_id;

-- ============================== THEO VẬN ĐƠN (stateful) ==============================

-- Trạng thái hiện tại của từng vận đơn
CREATE TABLE IF NOT EXISTS logistics.shipment_state (
  shipment_id           String,
  status                String,     -- trạng thái theo ref_status_transition: CREATED … DELIVERED / RETURNED / CANCELLED
  phase                 String,     -- ORDER / FIRST_MILE / MIDDLE_MILE / LAST_MILE / RETURN
  health                String,     -- OK / STUCK / LOST (theo thời gian không có sự kiện)
  sla_status            String,     -- ON_TRACK / AT_RISK (quá hạn một chặng) / MET / BREACHED
  current_facility_id   String,
  service_type_id       String,
  source_channel        String,
  created_at            Nullable(DateTime64(3, 'Asia/Ho_Chi_Minh')),
  promised_delivery_at  Nullable(DateTime64(3, 'Asia/Ho_Chi_Minh')),
  completed_at          Nullable(DateTime64(3, 'Asia/Ho_Chi_Minh')),   -- delivered / returned_to_sender / order_cancelled
  e2e_transit_s         Nullable(Float64),
  pickup_lead_s         Nullable(Float64),
  first_mile_s          Nullable(Float64),
  origin_po_dwell_s     Nullable(Float64),
  total_hub_dwell_s     Nullable(Float64),
  last_mile_s           Nullable(Float64),
  sla_met               Nullable(UInt8),
  attempt_count         UInt8,
  first_attempt_success Nullable(UInt8),
  is_redelivery         Nullable(UInt8),
  cod_amount_vnd        Int64,
  cod_collected_vnd     Nullable(Int64),
  last_event_type       String,
  last_event_time       Nullable(DateTime64(3, 'Asia/Ho_Chi_Minh')),
  updated_at            DateTime64(3, 'Asia/Ho_Chi_Minh'),
  ingested_at           DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY shipment_id;

-- Cảnh báo: STUCK, LOST, SLA_AT_RISK, ABNORMAL_ROUTE, ORPHAN_EVENT, MULTIPLE_FAILURES, LONG_HUB_DWELL, COD_SHORTFALL
CREATE TABLE IF NOT EXISTS logistics.anomaly_alerts (
  detected_at  DateTime64(3, 'Asia/Ho_Chi_Minh'),
  shipment_id  String,            -- rỗng với COD_SHORTFALL
  facility_id  String,
  anomaly_type String,
  severity     String,            -- WARNING / CRITICAL
  detail       String,
  record_ref   String,            -- khóa join với sim_labels.record_ref: event_id liên quan; remit_id với COD_SHORTFALL
  ingested_at  DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (detected_at, anomaly_type);

-- Sự kiện không áp vào trạng thái vận đơn, kèm lý do: INVALID_TRANSITION / DUPLICATE_EVENT / LATE_EVENT
CREATE TABLE IF NOT EXISTS logistics.rejected_events (
  detected_at     DateTime64(3, 'Asia/Ho_Chi_Minh'),
  reason          String,
  event_id        String,
  shipment_id     String,
  event_type      String,
  event_time      DateTime64(3, 'Asia/Ho_Chi_Minh'),
  processing_time DateTime64(3, 'Asia/Ho_Chi_Minh'),
  facility_id     String,
  from_state      String,                                    -- INVALID_TRANSITION: trạng thái lúc nhận sự kiện
  watermark       Nullable(DateTime64(3, 'Asia/Ho_Chi_Minh')),  -- LATE_EVENT: watermark lúc bị loại
  ingested_at     DateTime64(3, 'Asia/Ho_Chi_Minh') DEFAULT now64(3)
) ENGINE = MergeTree
ORDER BY (reason, detected_at);

-- ============================== TIẾN ĐỘ QUERY STREAMING ==============================

CREATE TABLE IF NOT EXISTS logistics.streaming_query_progress (
  event_ts                  DateTime,
  query_name                String,
  batch_id                  Int64,    -- -1: nhịp tim khi query rảnh, các cột sau bằng 0
  num_input_rows            Int64,
  input_rows_per_second     Float64,
  processed_rows_per_second Float64,
  batch_duration_ms         Int64,
  add_batch_ms              Int64,
  state_num_rows_total      Int64,
  state_memory_bytes        Int64,
  num_dropped_late_rows     Int64,
  ingested_at               DateTime DEFAULT now()
) ENGINE = MergeTree
ORDER BY (query_name, event_ts);
