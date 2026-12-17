# Hệ thống xử lý và phân tích dữ liệu vận đơn thời gian thực

Tiếp nhận đơn hàng và sự kiện vận chuyển từ nhiều nguồn, chuẩn hóa, theo dõi vòng đời từng vận đơn trên dòng sự kiện,
phát hiện bất thường và hiển thị trên dashboard. Dữ liệu do bộ giả lập sinh ra; mỗi lỗi được tiêm đều có nhãn để đo
recall, precision và thời gian phát hiện.

```
Đơn nội bộ (PostgreSQL) ── Debezium CDC ─┐
Đơn của sàn (REST) ─────── cổng API ─────┴─► chuẩn hóa (Kafka Streams) ─► đơn chuẩn / đơn bị từ chối ─┐
Máy quét, ứng dụng giao hàng, tài chính ────────────────────────────────► Kafka ───────────────────────┤
                                                                                                       ▼
                        Grafana (vận hành, cảnh báo) ◄─ ClickHouse ◄─ Spark Structured Streaming (3 truy vấn)
                        Superset (phân tích)         ◄─┘
```

## Cài đặt

Cần Docker có Compose và khoảng 8 GB bộ nhớ cho Docker. Chạy các lệnh ở thư mục gốc của repo.

```bash
# 1. Nạp người bán, bảng giá, cấu hình SLA. Chạy trước bước 2: module chuẩn hóa đọc các bảng này lúc khởi động.
docker compose -f docker/docker-compose.yml --profile sim run --rm simulator python -m simulation.oms.oms_seed

# 2. Khởi động phần còn lại (bảng ClickHouse, dashboard, luật cảnh báo, bộ đọc CDC được tạo tự động)
docker compose -f docker/docker-compose.yml up -d normalizer connect-init streaming grafana superset
```

| Dịch vụ | Địa chỉ | Tài khoản |
|---|---|---|
| Grafana | http://localhost:3000 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |
| Cổng API đối tác (tài liệu API) | http://localhost:8000/docs | — |
| ClickHouse HTTP | http://localhost:8123 | admin / admin |

Lần đầu Superset cần vài phút để tạo cơ sở dữ liệu và nạp dashboard.

## Sinh dữ liệu và đánh giá

```bash
# Tạo đơn trong 10 phút, 2 đơn/giây, vòng đời nén 2000 lần (1 giờ nghiệp vụ = 1,8 giây).
# Lệnh chạy thêm 7–10 phút nữa mới kết thúc vì phải đợi các đơn cuối đi hết hành trình.
docker compose -f docker/docker-compose.yml --profile sim run --rm simulator \
  python -m simulation.generator.event_generator --duration 600 --run-id demo

# So kết quả với nhãn; đợi khoảng 4 phút sau khi bộ giả lập dừng để các cảnh báo hẹn giờ ghi xong
docker compose -f docker/docker-compose.yml --profile sim run --rm simulator \
  python -m simulation.ground_truth.evaluate --run-id demo
```

Mỗi lần chạy dùng một `--run-id` mới: nhãn được lưu theo mã này, dùng lại mã cũ thì công cụ đánh giá gộp nhãn của cả hai lần.

Thêm `--fault-rate LOẠI=TỶ_LỆ` (lặp được) để tăng một loại lỗi, ví dụ `--fault-rate STUCK=0.15`; `ALL=0` tắt mọi lỗi.

## Kết quả

Lần chạy 30 phút trên một máy (Ryzen 7 5700X, Docker 7,7 GB bộ nhớ), 2 đơn/giây, tỷ lệ lỗi mặc định: 3.543 đơn, hơn 54.000 sự kiện.

| Chỉ số | Kết quả |
|---|---|
| Đơn sai dữ liệu, lệch cước, địa chỉ cần chuẩn hóa | Phát hiện / xử lý đúng 57/57, 99/99, 549/549; không báo sai |
| Mất tín hiệu, sai hub, sự kiện không có đơn, nộp thiếu COD, gửi lặp | Recall 100 %; precision 100 %, riêng mất tín hiệu 89,2 % |
| Quét sai quy trình | Recall 100 %, precision 36,7 % (báo sai do sự kiện trễ quá watermark 60 giây) |
| Sự kiện trễ quá 60 giây | Recall 84,1 %; từ 70 giây trở lên 100 % |
| KPI theo cửa sổ so với bảng chi tiết | Lệch tối đa 1,1 % |
| Vào Kafka → truy vấn được ở ClickHouse | p50 5,9 giây, p95 10,3 giây |
| Xử lý một micro-batch (chu kỳ 10 giây) | p50 1,0–1,7 giây, p95 1,5–2,4 giây |

![Dashboard vận hành](docs/report/images/grafana_toan_tuyen.png)

![Phần cảnh báo khi lỗi tăng](docs/report/images/grafana_tang_loi.png)

![Dashboard kinh doanh](docs/report/images/superset_kinh_doanh.png)

![Dashboard chất lượng giao hàng](docs/report/images/superset_chat_luong.png)

## Kiểm thử

```bash
docker compose -f docker/docker-compose.yml --profile build run --rm gradle gradle test   # Java, không cần cài JDK
```

## Cấu trúc

| Thư mục | Nội dung |
|---|---|
| `simulation/` | Bộ giả lập, dữ liệu tham chiếu, tiêm lỗi và nhãn, công cụ đánh giá |
| `services/partner_gateway/` | Cổng API nhận đơn của sàn |
| `pipeline/` | Java: `normalize-core` (quy tắc chuẩn hóa), `normalize-streams` (Kafka Streams), `streaming` (Spark) |
| `docker/` | Docker Compose, bảng và khung nhìn ClickHouse, dashboard Grafana, Superset |
| `_dim_out/` | Dữ liệu tham chiếu đã sinh sẵn (địa giới, mạng lưới, bảng chuyển trạng thái) |
| `docs/` | [Nguồn dữ liệu](docs/data_sources.md), [dữ liệu mẫu](docs/data_samples.md), [báo cáo LaTeX](docs/report/) |
