-- Bảng dim cho view Grafana / Superset, nạp từ _dim_out/*.csv (mount vào user_files/refs của server).
-- Chạy lại được: TRUNCATE rồi nạp lại, nên sinh lại _dim_out thì chỉ cần chạy lại clickhouse-init.

-- file(): khớp cột theo header CSV, bỏ các cột CSV không khai báo trong cấu trúc
SET input_format_skip_unknown_fields = 1;

CREATE TABLE IF NOT EXISTS logistics.dim_region (
  region_id   String,
  region_name String
) ENGINE = MergeTree ORDER BY region_id;

CREATE TABLE IF NOT EXISTS logistics.dim_branch (
  branch_id   String,
  branch_name String,
  region_id   String
) ENGINE = MergeTree ORDER BY branch_id;

CREATE TABLE IF NOT EXISTS logistics.dim_province (
  province_id         String,
  province_name       String,
  province_name_short String,
  region_id           String,
  is_remote           Bool
) ENGINE = MergeTree ORDER BY province_id;

-- Denormalize chi nhánh / vùng / tỉnh để view chỉ cần join một bảng
CREATE TABLE IF NOT EXISTS logistics.dim_facility (
  facility_id      String,
  facility_name    String,
  facility_type    String,
  branch_id        String,
  branch_name      String,
  region_id        String,
  region_name      String,
  province_id      String,
  province_name    String,
  capacity_per_day UInt32
) ENGINE = MergeTree ORDER BY facility_id;

CREATE TABLE IF NOT EXISTS logistics.dim_partner (
  partner_id   String,
  partner_name String,
  partner_type String
) ENGINE = MergeTree ORDER BY partner_id;

CREATE TABLE IF NOT EXISTS logistics.dim_service_type (
  service_type_id String,
  service_name    String,
  speed_tier      String
) ENGINE = MergeTree ORDER BY service_type_id;

CREATE TABLE IF NOT EXISTS logistics.ref_failure_reason (
  reason_code       String,
  reason_name_vi    String,
  category          String,
  is_customer_fault Bool
) ENGINE = MergeTree ORDER BY reason_code;

TRUNCATE TABLE logistics.dim_region;
INSERT INTO logistics.dim_region
SELECT * FROM file('refs/dim_region.csv', 'CSVWithNames', 'region_id String, region_name String');

TRUNCATE TABLE logistics.dim_branch;
INSERT INTO logistics.dim_branch
SELECT * FROM file('refs/dim_branch.csv', 'CSVWithNames', 'branch_id String, branch_name String, region_id String');

TRUNCATE TABLE logistics.dim_province;
INSERT INTO logistics.dim_province
SELECT * FROM file('refs/dim_province.csv', 'CSVWithNames',
  'province_id String, province_name String, province_name_short String, region_id String, is_remote Bool');

TRUNCATE TABLE logistics.dim_facility;
INSERT INTO logistics.dim_facility
SELECT f.facility_id, f.facility_name, f.facility_type, f.branch_id, b.branch_name, b.region_id, r.region_name,
       f.province_id, p.province_name, f.capacity_per_day
FROM file('refs/dim_facility.csv', 'CSVWithNames',
  'facility_id String, facility_name String, facility_type String, branch_id String, province_id String,
   capacity_per_day UInt32') AS f
LEFT JOIN logistics.dim_branch AS b ON f.branch_id = b.branch_id
LEFT JOIN logistics.dim_region AS r ON b.region_id = r.region_id
LEFT JOIN logistics.dim_province AS p ON f.province_id = p.province_id;

TRUNCATE TABLE logistics.dim_partner;
INSERT INTO logistics.dim_partner
SELECT * FROM file('refs/dim_partner.csv', 'CSVWithNames', 'partner_id String, partner_name String, partner_type String');

TRUNCATE TABLE logistics.dim_service_type;
INSERT INTO logistics.dim_service_type
SELECT * FROM file('refs/dim_service_type.csv', 'CSVWithNames',
  'service_type_id String, service_name String, speed_tier String');

TRUNCATE TABLE logistics.ref_failure_reason;
INSERT INTO logistics.ref_failure_reason
SELECT * FROM file('refs/ref_failure_reason.csv', 'CSVWithNames',
  'reason_code String, reason_name_vi String, category String, is_customer_fault Bool');
