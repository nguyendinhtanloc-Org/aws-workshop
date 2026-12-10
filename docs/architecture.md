# Kiến trúc hệ thống (Architecture)

Kiến trúc đích theo Proposal v5.0 ([ADR 004](adr/004-webhook-first-over-polling.md) + [ADR 005](adr/005-athena-serverless-iceberg-over-spark-glue.md)): **Webhook-first, SQS FIFO, và Serverless Apache Iceberg trên Trino / Amazon Athena Engine v3**. Mỗi tầng chỉ có đúng một nguồn sự thật, và mọi bản ghi đều có đường đi rõ ràng kể cả khi gặp lỗi.

---

## 1. Luồng dữ liệu (Data Flow)

```mermaid
flowchart TD
  subgraph ingest["1. Ingestion Layer"]
    WH["GHN Webhook<br/>(create / switch_status / update_weight)"]
    APIGW["API Gateway / Local HTTP Receiver"]
    RECEIVER["Webhook Receiver Lambda"]
    RAW[("S3 Raw<br/>(30-day hot -> Glacier)")]
    WATCH[("DynamoDB Watchlist")]
    FIFO[("SQS FIFO<br/>(MessageGroupId = order_code)")]
    CRON["EventBridge<br/>(03:00 ICT daily)"]
    RECON["Reconciler Lambda<br/>(Fencing Lease + Hash)"]
  end

  subgraph serve["2. Real-time Serving Layer"]
    PROC["Lambda Processor"]
    DDB[("DynamoDB Orders<br/>(Point Lookup)")]
    DLQ["SQS DLQ"]
  end

  subgraph analytics["3. Lakehouse Analytics Layer"]
    BRONZE[("S3 / MinIO Bronze<br/>(JSON + Iceberg Events)")]
    STAGING[("Iceberg Staging<br/>(normalized_orders)")]
    EVENTS[("Silver: order_events<br/>(append-only)")]
    ORDERS[("Silver: orders<br/>(current state)")]
    GOLD[("Gold: delivery_kpis")]
    QS["Athena v3 / QuickSight"]
  end

  WH --> APIGW --> RECEIVER
  RECEIVER --> RAW
  RECEIVER --> WATCH
  RECEIVER --> FIFO
  CRON --> RECON --> FIFO
  WATCH -.-> RECON
  FIFO --> PROC
  PROC --> DDB
  PROC -->|validation or write error| DLQ
  PROC --> BRONZE
  BRONZE --> STAGING
  STAGING --> EVENTS
  STAGING --> ORDERS
  ORDERS --> GOLD
  ORDERS --> QS
  GOLD --> QS
```

---

## 2. Phân tầng lưu trữ & Nguồn sự thật (Source of Truth)

| Tầng | Lưu trữ | Nguồn sự thật cho | Vòng đời (Retention) |
|---|---|---|---|
| **Raw** | S3 `raw/` | Sao lưu nguyên vẹn mọi payload Webhook, Master Data và Reconciliation | 30 ngày nóng → Glacier, hết hạn sau 365 ngày |
| **Bronze** | S3 / MinIO `s3://warehouse/bronze_staging/raw/` + `iceberg.bronze_staging.ghn_events` | Chỉ mục sự kiện bất biến kèm cột cuối `raw_uri` trỏ về JSON gốc và mã băm `raw_sha256` | 90 ngày |
| **Quarantine** | Iceberg `bronze_staging.quarantine_records` | Cách ly bản ghi lỗi kiểu dữ liệu, ngoài ngưỡng hoặc sai trạng thái kèm `failed_rules`, `error_detail`, `raw_uri` | 90 ngày |
| **Staging** | Iceberg `bronze_staging.normalized_orders` | Bản ghi phẳng đã chuẩn hóa kiểu dữ liệu và tính toán vòng đời | Lớp trung gian làm mới idempotent |
| **Silver** | Iceberg `ghn_analytics.order_events` & `orders` | Lịch sử chuyển trạng thái (append-only) và trạng thái hiện hành của đơn | Không giới hạn |
| **Gold** | Iceberg `ghn_analytics.delivery_kpis` | Chỉ số KPI vận hành tổng hợp theo ngày (không chứa PII) | Không giới hạn |
| **Serving** | DynamoDB `orders` | Tra cứu nhanh 1 đơn hàng theo mã đơn (`pk = ORDER#<code>`) | Không giới hạn |
| **Failed** | SQS DLQ | Mọi bản ghi lỗi chờ kiểm tra nguyên nhân và đẩy lại qua `scripts/replay_dlq.py` | 14 ngày |

Quy tắc cốt lõi: **Không bao giờ làm rơi bản ghi (zero silent drop)**. Bản ghi lỗi cấu trúc hoặc lỗi ghi đều được giữ lại ở SQS / DLQ kèm lý do cụ thể.

---

## 3. Trách nhiệm từng thành phần

| Thành phần | Trách nhiệm chính | Không làm việc này |
|---|---|---|
| **API Gateway / Local Receiver** | Mở HTTPS endpoint nhận POST từ GHN | Không xử lý nghiệp vụ |
| **Webhook Receiver (`webhook_handler.py`)** | Xác thực `hmac` / `shared_token`, enrich `created_date` (khi bật), đăng ký Watchlist, lưu S3 Raw, đẩy SQS FIFO | Không tổng hợp KPI, không ghi bảng Orders |
| **Reconciler (`reconciler.py`)** | Quét đơn mở trong Watchlist lúc 03:00 sáng, khóa Fencing Lease, so khớp `business_hash` và bù sự kiện bị rớt | Không tạo đơn hàng mới |
| **SQS FIFO** | Giữ thứ tự sự kiện theo `order_code`, chống trùng lặp trong cửa sổ 5 phút | Không lưu trữ dài hạn |
| **Lambda Processor (`processor/`)** | Biến đổi dữ liệu, áp dụng State Machine ghi DynamoDB và lưu Bronze Iceberg | Không tính toán báo cáo tổng hợp |
| **Trino / Athena Engine v3** | Thực thi `MERGE INTO` idempotent sang Silver, tổng hợp Gold và tạo View che mờ PII | Không phục vụ tra cứu OLTP theo từng khách lẻ |

---

## 4. Máy trạng thái hai cấp (Two-Level State Machine)

Áp dụng đồng nhất trên cả **DynamoDB Conditional Put** ([ddb_writer.py](../src/lambda/processor/ddb_writer.py)) và **Iceberg `MERGE INTO`** ([03_merge_orders.sql](../sql/03_merge_orders.sql), [run_lakehouse_local.py](../scripts/run_lakehouse_local.py)):

```text
is_terminal  >  delivery_attempt  >  phase_rank  >  updated_at
```

1. **Bảo vệ trạng thái kết thúc (`is_terminal`)**: Nhóm trạng thái cuối (`delivered`, `returned`, `cancel`/`cancelled`, `exception`, `lost`, `damage`, `scrap`) là bất biến — các sự kiện cũ đến muộn không bao giờ ghi đè được.
2. **Hỗ trợ giao lại nhiều lần (`delivery_attempt`)**: Tính bằng `1 + số lần delivery_fail trước đó trong mảng log`. Trạng thái `delivery_fail` / `failed` **không phải** terminal nên lần giao thứ 2 (`attempt = 2`) hợp lệ ghi đè lên lần 1 (`attempt = 1`).
3. **Chống lệch đồng hồ trong cùng lượt giao (`phase_rank`)**: So sánh thứ bậc giai đoạn (`pending: 10` → `picked: 20` → `in_transit: 30` → `delivering: 40` → `delivery_fail: 50` → `returning: 60` → `terminal: 100`) trước khi xét `updated_at`.

---

## 5. Phụ thuộc giữa các Stack AWS CDK

```text
BaseStack (S3 Raw/Curated/AthenaResults, KMS CMK, DynamoDB Orders & Watchlist)
├── IngestionStack   (API Gateway, WebhookReceiver, SQS FIFO + DLQ, Reconciler, MasterData, Secrets)
├── ProcessingStack  (Processor Lambda, Processing DLQ, SQS Event Source Mapping)
├── AnalyticsStack   (Glue Data Catalog `ghn_analytics`, Athena v3 Workgroup)
└── MonitoringStack  (CloudWatch Dashboard, Alarms 5xx/DLQ/Lag, SNS Alerts, Monthly Budget)
```

Mặc định `BaseStack` **không khởi tạo VPC/NAT Gateway** (`with_vpc=False`) vì toàn bộ dịch vụ đều là serverless, giúp giữ tổng chi phí ước tính khoảng **~\$40/tháng** (nằm gọn trong gói \$200 AWS Credit).

---

## 6. Hiện trạng triển khai

- **Đã hoàn thành trong repo**:
  - Toàn bộ 5 stack CDK (`Base`, `Ingestion`, `Processing`, `Analytics`, `Monitoring`); đã gỡ bỏ hoàn toàn Kinesis Data Streams, Firehose và Glue Spark khỏi hạ tầng.
  - Luồng Webhook Receiver, Reconciler (kèm Fencing Lease + `business_hash`), Processor Two-Level State Machine và lưu trữ Bronze Iceberg.
  - Bộ SQL & runner Lakehouse hoàn chỉnh cho `bronze_staging` → `silver.order_events` → `silver.orders` → `gold.delivery_kpis` và View che mờ PII `orders_masked`.
- **Hạng mục mở rộng tiếp theo trên AWS**:
  - Đóng gói AWS Step Functions tự động hóa lịch chạy chuỗi SQL Athena (`02` → `03` → Gold → `04_maintenance.sql`).
  - Xuất cấu hình bảng biểu Amazon QuickSight thành mã nguồn khi kết nối tài khoản BI.

---

## 7. Lịch sử quyết định kiến trúc (ADRs)

- [ADR 001: Sử dụng AWS CDK với Python](adr/001-cdk-python.md)
- [ADR 002: Thiết kế khóa phân vùng DynamoDB](adr/002-dynamodb-partition-key.md)
- [ADR 003: Chọn Amazon Athena thay cho Redshift](adr/003-athena-over-redshift.md)
- [ADR 004: Thu thập dữ liệu ưu tiên Webhook thay vì Polling liên tục](adr/004-webhook-first-over-polling.md)
- [ADR 005: Dùng Athena v3 Serverless Iceberg MERGE thay cho AWS Glue Spark](adr/005-athena-serverless-iceberg-over-spark-glue.md)
- [ADR 006: Bảo vệ dữ liệu cá nhân & Lưu trữ theo Luật 91/2025/QH15](adr/006-data-privacy-retention-under-law-91-2025.md)
