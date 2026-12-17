-- View cho Grafana / Superset.
-- View chỉ gom phần cộng dồn của SummingMergeTree, đọc FINAL và gắn tên từ dim; giữ cột thời gian để dashboard tự lọc
-- rồi mới tính tỷ lệ (tính sẵn trong view thì tỷ lệ lẫn mọi lần chạy).
-- CREATE OR REPLACE: sửa view thì chỉ cần chạy lại clickhouse-init.

-- Sản lượng đơn theo bưu cục nhận / chi nhánh / vùng
CREATE OR REPLACE VIEW logistics.v_order_volume_facility AS
SELECT k.window_start AS window_start, k.window_end AS window_end, k.pickup_facility_id AS facility_id,
       d.facility_name AS facility_name, d.branch_name AS branch_name, d.region_name AS region_name,
       sum(k.order_count) AS order_count
FROM logistics.kpi_order_volume_facility AS k
LEFT JOIN logistics.dim_facility AS d ON k.pickup_facility_id = d.facility_id
GROUP BY window_start, window_end, facility_id, facility_name, branch_name, region_name;

-- Doanh thu cước / COD thu. Cửa sổ trượt 1 phút dài 2 phút: mỗi khoản nằm trong 2 cửa sổ, muốn tổng cả kỳ thì lấy cửa sổ
-- không chồng nhau (phút chẵn: toMinute(window_start) % 2 = 0)
CREATE OR REPLACE VIEW logistics.v_financial_facility AS
SELECT k.window_start AS window_start, k.window_end AS window_end, k.facility_id AS facility_id,
       d.facility_name AS facility_name, d.branch_name AS branch_name, d.region_name AS region_name,
       sum(k.total_revenue_vnd) AS total_revenue_vnd, sum(k.fee_adjustment_vnd) AS fee_adjustment_vnd,
       sum(k.return_fee_vnd) AS return_fee_vnd, sum(k.total_cod_vnd) AS total_cod_vnd,
       sum(k.cod_delivered_count) AS cod_delivered_count
FROM logistics.kpi_financial AS k
LEFT JOIN logistics.dim_facility AS d ON k.facility_id = d.facility_id
GROUP BY window_start, window_end, facility_id, facility_name, branch_name, region_name;

-- Luồng vào / ra cơ sở và giao thất bại
CREATE OR REPLACE VIEW logistics.v_facility_flow AS
SELECT k.window_start AS window_start, k.window_end AS window_end, k.facility_id AS facility_id,
       d.facility_name AS facility_name, d.facility_type AS facility_type, d.branch_name AS branch_name,
       d.region_name AS region_name, sum(k.inbound_count) AS inbound_count, sum(k.outbound_count) AS outbound_count,
       sum(k.failed_delivery_count) AS failed_delivery_count, sum(k.out_for_delivery_count) AS out_for_delivery_count
FROM logistics.kpi_facility_flow AS k
LEFT JOIN logistics.dim_facility AS d ON k.facility_id = d.facility_id
GROUP BY window_start, window_end, facility_id, facility_name, facility_type, branch_name, region_name;

-- Lý do giao thất bại, kèm tên tiếng Việt
CREATE OR REPLACE VIEW logistics.v_failure_reason AS
SELECT k.window_start AS window_start, k.window_end AS window_end, k.failure_reason_code AS failure_reason_code,
       r.reason_name_vi AS reason_name, r.is_customer_fault AS is_customer_fault,
       sum(k.failed_delivery_count) AS failed_delivery_count
FROM logistics.kpi_failure_reason AS k
LEFT JOIN logistics.ref_failure_reason AS r ON k.failure_reason_code = r.reason_code
GROUP BY window_start, window_end, failure_reason_code, reason_name, is_customer_fault;

-- Trạng thái hiện tại từng vận đơn
CREATE OR REPLACE VIEW logistics.v_shipment_state AS
SELECT s.*, s.status NOT IN ('DELIVERED', 'RETURNED', 'CANCELLED') AND s.health != 'LOST' AS in_process,
       d.facility_name AS facility_name, d.facility_type AS facility_type, d.branch_name AS branch_name,
       d.region_name AS region_name
FROM (SELECT * FROM logistics.shipment_state FINAL) AS s
LEFT JOIN logistics.dim_facility AS d ON s.current_facility_id = d.facility_id;

-- Cảnh báo kèm tên cơ sở
CREATE OR REPLACE VIEW logistics.v_anomaly_alerts AS
SELECT a.detected_at AS detected_at, a.anomaly_type AS anomaly_type, a.severity AS severity,
       a.shipment_id AS shipment_id, a.facility_id AS facility_id, d.facility_name AS facility_name,
       d.branch_name AS branch_name, d.region_name AS region_name, a.detail AS detail, a.record_ref AS record_ref,
       transform(a.anomaly_type,
                 ['STUCK', 'LOST', 'SLA_AT_RISK', 'ABNORMAL_ROUTE', 'ORPHAN_EVENT', 'MULTIPLE_FAILURES',
                  'LONG_HUB_DWELL', 'COD_SHORTFALL'],
                 ['Mất tín hiệu', 'Nghi thất lạc', 'Nguy cơ trễ hạn', 'Đến sai hub', 'Sự kiện không có đơn',
                  'Giao thất bại nhiều lần', 'Lưu hub quá lâu', 'Nộp thiếu COD'], a.anomaly_type) AS anomaly_name
FROM logistics.anomaly_alerts AS a
LEFT JOIN logistics.dim_facility AS d ON a.facility_id = d.facility_id;
