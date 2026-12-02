# Changelog

Mọi thay đổi đáng chú ý của dự án được ghi nhận tại đây theo chuẩn [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- **Webhook Ingestion (`src/lambda/ingestor/`)**: Nhận callback GHN qua API Gateway / local HTTP receiver, hỗ trợ xác thực `hmac` và `shared_token`, tự động làm giàu `created_date` từ GHN Order Detail, đăng ký Watchlist và đẩy vào SQS FIFO.
- **Reconciliation Worker (`reconciler.py`)**: Đối soát hằng ngày các đơn chưa kết thúc trên Watchlist với cơ chế khóa phân tán **Fencing Lease** (`#RECON`) và lọc trùng `business_hash`.
- **Two-Level State Machine (`src/lambda/processor/`)**: Xử lý thứ tự ưu tiên `is_terminal > delivery_attempt > phase_rank > updated_at` đồng nhất trên cả DynamoDB (`ddb_writer.py`) và Iceberg (`sql/03_merge_orders.sql`, `run_lakehouse_local.py`).
- **Local Lakehouse (`docker-compose.yml`, `sql/`, `scripts/`)**: Môi trường LocalStack + MinIO + Iceberg REST + Trino hoàn chỉnh cho luồng Bronze → Staging → Silver (`order_events`, `orders`) → Gold (`delivery_kpis`), kèm View che mờ PII (`05_create_masked_views.sql`) theo Luật 91/2025/QH15.
- **Testing & Tooling**: Bộ kiểm thử tích hợp/E2E (`smoke_local_pipeline.py`, `verify_webhook_replay.py`, `validate_lakehouse.py`), bộ sinh 10k sự kiện chaos (`simulate_webhook.py`) và hỗ trợ `pyngrok` static domain.

### Changed
- Đơn giản hóa `AnalyticsStack` sang Glue Data Catalog + Athena Engine v3 Workgroup; tắt tạo VPC/NAT Gateway mặc định để tối ưu chi phí (~$33/tháng).
- Chuẩn hóa lại tên các script, file SQL và toàn bộ tài liệu kỹ thuật trong `docs/`.

### Removed
- Gỡ bỏ kiến trúc cũ dùng Kinesis Data Streams, Kinesis Firehose và các script thăm dò API tạm thời (`probe_*.py`, `diagnose_network.py`).
