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

-- ============================== PHÂN TÍCH (Superset) ==============================
-- Đọc bảng chi tiết nên đủ cả sự kiện trễ quá watermark (kpi_* bỏ qua). region_name luôn là vùng của bưu cục phát /
-- nơi xảy ra sự kiện, cùng tên cột ở mọi view để một bộ lọc áp được cho cả dashboard.

-- Một dòng / vận đơn: đơn đã chuẩn hóa + kết quả hành trình + cước chốt của tài chính (S7)
CREATE OR REPLACE VIEW logistics.v_shipment AS
WITH 2000 / 3600 AS h   -- giây thật → giờ nghiệp vụ: TIME_SCALE của bộ sinh / 3600
SELECT o.shipment_id AS shipment_id, o.created_at AS created_at, s.completed_at AS completed_at,
       transform(o.source_channel, ['OMS_WEB', 'OMS_APP', 'PARTNER_API'], ['Web', 'App', 'API đối tác'],
                 o.source_channel) AS channel_name,
       if(o.partner_id = '', 'Không qua đối tác', pn.partner_name) AS partner_name,
       sv.service_name AS service_name,
       transform(o.zone_type, ['INNER_CITY', 'SAME_PROVINCE', 'INTER_PROVINCE', 'REMOTE'],
                 ['Nội thành', 'Nội tỉnh', 'Liên tỉnh', 'Vùng xa'], o.zone_type) AS zone_name,
       o.merchant_id AS merchant_id,
       ps.province_name_short AS sender_province_name, pr.province_name_short AS receiver_province_name,
       fp.region_name AS pickup_region_name, fp.branch_name AS pickup_branch_name,
       -- trống khi không tra được xã của địa chỉ nhận (WARD_UNRESOLVED) nên chưa biết bưu cục phát
       if(fd.region_name = '', 'Chưa xác định', fd.region_name) AS region_name,
       if(fd.branch_name = '', 'Chưa xác định', fd.branch_name) AS branch_name,
       -- kết cục
       multiIf(s.health = 'LOST', 'Nghi thất lạc', s.status = 'DELIVERED', 'Giao thành công', s.status = 'RETURNED',
               'Hoàn hàng', s.status = 'CANCELLED', 'Đã hủy', 'Đang xử lý') AS outcome,
       s.sla_met AS sla_met,                               -- chỉ có với đơn giao thành công
       s.first_attempt_success AS first_attempt_success,   -- chỉ có với đơn đã tới bước giao
       s.attempt_count AS attempt_count,
       -- tiền
       o.total_fee_vnd AS quoted_fee_vnd,                  -- cước dự kiến lúc tạo đơn
       f.final_fee_vnd AS final_fee_vnd,                   -- cước chốt, 0 = chưa lấy hàng
       if(f.final_fee_vnd > 0, f.final_fee_vnd - o.total_fee_vnd, 0) AS fee_adjustment_vnd,
       f.return_fee_vnd AS return_fee_vnd,
       f.final_fee_vnd + f.return_fee_vnd AS revenue_vnd,
       o.cod_amount_vnd AS cod_amount_vnd, ifNull(s.cod_collected_vnd, 0) AS cod_collected_vnd,
       o.fee_check_status = 'MISMATCH' AS fee_mismatch,
       -- thời lượng, giờ nghiệp vụ
       s.e2e_transit_s * h AS e2e_h, s.pickup_lead_s * h AS pickup_lead_h, s.first_mile_s * h AS first_mile_h,
       s.origin_po_dwell_s * h AS origin_po_dwell_h, s.total_hub_dwell_s * h AS hub_dwell_h,
       s.last_mile_s * h AS last_mile_h
FROM (SELECT * FROM logistics.orders FINAL) AS o
LEFT JOIN (SELECT * FROM logistics.shipment_state FINAL) AS s ON o.shipment_id = s.shipment_id
LEFT JOIN (
  SELECT shipment_id,
         sumIf(JSONExtractInt(payload, 'total_fee_vnd'), event_type = 'fee_confirmed')
           + sumIf(JSONExtractInt(payload, 'new_total_fee_vnd'), event_type = 'fee_adjusted') AS final_fee_vnd,
         sumIf(JSONExtractInt(payload, 'return_fee_vnd'), event_type = 'return_fee_charged') AS return_fee_vnd
  FROM logistics.shipment_events FINAL
  WHERE event_type IN ('fee_confirmed', 'fee_adjusted', 'return_fee_charged')
  GROUP BY shipment_id
) AS f ON o.shipment_id = f.shipment_id
LEFT JOIN logistics.dim_partner AS pn ON o.partner_id = pn.partner_id
LEFT JOIN logistics.dim_service_type AS sv ON o.service_type_id = sv.service_type_id
LEFT JOIN logistics.dim_province AS ps ON o.sender_province_id = ps.province_id
LEFT JOIN logistics.dim_province AS pr ON o.receiver_province_id = pr.province_id
LEFT JOIN logistics.dim_facility AS fp ON o.pickup_facility_id = fp.facility_id
LEFT JOIN logistics.dim_facility AS fd ON o.delivery_facility_id = fd.facility_id;

-- Một dòng / lượt giao đã có kết quả (S5 delivered / failed_delivery)
CREATE OR REPLACE VIEW logistics.v_delivery_attempt AS
SELECT e.event_time AS event_time, e.shipment_id AS shipment_id, JSONExtractInt(e.payload, 'attempt_no') AS attempt_no,
       JSONExtractString(e.payload, 'shipper_id') AS shipper_id, e.event_type = 'failed_delivery' AS failed,
       r.reason_name_vi AS reason_name, sv.service_name AS service_name,
       d.facility_name AS facility_name, d.branch_name AS branch_name, d.region_name AS region_name
FROM (SELECT * FROM logistics.shipment_events FINAL WHERE event_type IN ('delivered', 'failed_delivery')) AS e
LEFT JOIN logistics.ref_failure_reason AS r ON JSONExtractString(e.payload, 'failure_reason_code') = r.reason_code
LEFT JOIN (SELECT shipment_id, service_type_id FROM logistics.orders FINAL) AS o ON e.shipment_id = o.shipment_id
LEFT JOIN logistics.dim_service_type AS sv ON o.service_type_id = sv.service_type_id
LEFT JOIN logistics.dim_facility AS d ON e.facility_id = d.facility_id;

-- Một dòng / phiếu nộp COD cuối ca
CREATE OR REPLACE VIEW logistics.v_cod_remittance AS
SELECT c.event_time AS event_time, c.remit_id AS remit_id, c.shipper_id AS shipper_id,
       c.expected_total_vnd AS expected_vnd, c.remitted_total_vnd AS remitted_vnd,
       c.expected_total_vnd - c.remitted_total_vnd AS shortfall_vnd,
       d.facility_name AS facility_name, d.branch_name AS branch_name, d.region_name AS region_name
FROM (SELECT * FROM logistics.cod_remittances FINAL) AS c
LEFT JOIN logistics.dim_facility AS d ON c.facility_id = d.facility_id;

-- Một dòng / lỗi của đơn bị từ chối (một đơn có thể nhiều lỗi: đếm đơn bằng uniqExact(dlq_id))
CREATE OR REPLACE VIEW logistics.v_order_reject AS
SELECT failed_at, dlq_id, source_channel, stage, splitByChar(':', error)[1] AS field, splitByChar(':', error)[2] AS error_code
FROM (SELECT failed_at, dlq_id, source_channel, stage, arrayJoin(errors) AS error FROM logistics.order_rejects FINAL);
