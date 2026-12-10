# Module 03: Data Lakehouse Core & Apache Iceberg (Trino / Athena v3)

- **Thành viên phụ trách:** Member 3 *(Data Lakehouse & Athena Iceberg Engineer)*
- **Kiến trúc tham chiếu:** [ADR 003](../adr/003-athena-over-redshift.md), [ADR 005](../adr/005-athena-serverless-iceberg-over-spark-glue.md), [docs/architecture.md](../architecture.md), [docs/data-contracts.md](../data-contracts.md)

---

## 1. Tổng quan & Phạm vi phụ trách

Module này xây dựng toàn bộ **tầng phân tích Lakehouse (Medallion Architecture)** trên chuẩn bảng mở **Apache Iceberg**: chuyển hóa dữ liệu sự kiện vận đơn thô từ **Bronze** → **Bronze Staging** → **Silver** (`order_events`, `orders`) → **Gold** (`delivery_kpis`) bằng SQL `MERGE INTO` hoàn toàn serverless (dùng **Trino 435** ở local để khớp cú pháp với **Amazon Athena Engine v3** trên AWS, thay thế hoàn toàn AWS Glue PySpark tốn kém).

### Danh sách mã nguồn sở hữu
- **SQL DDL / DML / Maintenance:**
  - [sql/01_create_iceberg_tables.sql](../../sql/01_create_iceberg_tables.sql) — DDL chuẩn cho Glue Data Catalog / Athena v3 (`order_events`, `orders`, `delivery_kpis`).
  - [sql/06_create_local_lakehouse.sql](../../sql/06_create_local_lakehouse.sql) — DDL khởi tạo schema & bảng Iceberg trên Trino local (`iceberg.bronze_staging`, `iceberg.ghn_analytics`).
  - [sql/02_merge_order_events.sql](../../sql/02_merge_order_events.sql) — Câu lệnh `MERGE INTO` bất biến (append-only) cho bảng lịch sử sự kiện `order_events`.
  - [sql/03_merge_orders.sql](../../sql/03_merge_orders.sql) — Câu lệnh `MERGE INTO` áp dụng Two-Level State Machine cho bảng trạng thái hiện hành `orders`.
  - [sql/07_refresh_gold_kpis.sql](../../sql/07_refresh_gold_kpis.sql) — Câu lệnh `MERGE INTO` nguyên tử tổng hợp bảng Gold `delivery_kpis` (FADR, Return Rate, Lead Time, COD, Shipping Fee, 0 cột PII).
  - [sql/04_maintenance.sql](../../sql/04_maintenance.sql) — Bảo trì nén file nhỏ (`OPTIMIZE BIN_PACK`) và dọn snapshot cũ (`VACUUM` / `expire_snapshots`).
- **Runtime & Local Lakehouse Scripts:**
  - [src/shared/trino_client.py](../../src/shared/trino_client.py) — Client HTTP kết nối Trino `/v1/statement`, chờ truy vấn hoàn tất và bắt lỗi commit Iceberg.
  - [src/lambda/processor/bronze.py](../../src/lambda/processor/bronze.py) — Ghi file JSON gốc vào `s3://warehouse/bronze_staging/raw/` và commit metadata sự kiện vào `iceberg.bronze_staging.ghn_events` (cột cuối `raw_uri`).
  - [scripts/init_lakehouse_local.py](../../scripts/init_lakehouse_local.py) — Khởi tạo idempotent các schema/bảng Iceberg local qua Trino (tự động `ALTER TABLE` nâng cấp cột mới không mất dữ liệu).
  - [scripts/project_bronze_to_staging.py](../../scripts/project_bronze_to_staging.py) — Đọc metadata Bronze + JSON trên MinIO, tính `delivery_attempt`, `phase_rank`, `lead_time_hours`, ép kiểu `Decimal` và `MERGE` vào `iceberg.bronze_staging.normalized_orders`.
  - [scripts/run_lakehouse_local.py](../../scripts/run_lakehouse_local.py) — Thực thi tuần tự `silver_order_events` → `silver_orders` → `gold_kpis` và hỗ trợ `--maintain` chạy `OPTIMIZE` + `expire_snapshots`.
  - [scripts/demo_lakehouse_dataset.py](../../scripts/demo_lakehouse_dataset.py) — Nạp bộ đơn mẫu đa trạng thái (giao lần 1, giao lại lần 2 + sự kiện stale, hoàn hàng, hủy, đang giao) để demo KPI thực tế.
  - [scripts/validate_lakehouse.py](../../scripts/validate_lakehouse.py) — Kiểm tra tính toàn vẹn dữ liệu xuyên suốt Staging → Silver → Gold.
- **Kiểm thử & Hạ tầng AWS:**
  - [tests/test_lakehouse_projection.py](../../tests/test_lakehouse_projection.py) & [tests/test_analytics_stack.py](../../tests/test_analytics_stack.py) — Unit test cho projection, quy tắc terminal state, Gold KPI SQL, maintenance và CDK template assertions.
  - [cdk/stacks/analytics_stack.py](../../cdk/stacks/analytics_stack.py) — Khai báo AWS Glue Data Catalog (`ghn_analytics`, `bronze_staging`), Athena v3 Workgroup (`ghn-analytics`), 2 Step Functions State Machine (`LakehouseCurationStateMachine`, `LakehouseMaintenanceStateMachine`) và 2 lịch EventBridge tách biệt khung giờ 02:00 ICT.

---

## 2. Đầu vào – Đầu ra (Contract)

| Chiều | Nguồn / Đích | Định dạng & Hợp đồng |
|---|---|---|
| **Đầu vào** | MinIO bucket `warehouse` (`bronze_staging/raw/*.json`) + bảng `iceberg.bronze_staging.ghn_events` | Mỗi dòng metadata chứa `event_id`, `order_code`, `status`, `event_time`, `ingest_time`, `raw_sha256` và cột cuối `raw_uri` trỏ tới JSON đơn đã chuẩn hóa. |
| **Cách ly lỗi (Quarantine)** | `iceberg.bronze_staging.quarantine_records` | Cách ly bản ghi sai kiểu dữ liệu, ngoài khoảng hợp lệ hoặc sai mã trạng thái kèm `failed_rules`, `error_detail`, `raw_uri`. |
| **Trung gian** | `iceberg.bronze_staging.normalized_orders` | Bản ghi phẳng đã chuẩn hóa kiểu dữ liệu (`timestamp`, `date`, `decimal`), bổ sung `delivery_attempt`, `phase_rank`, `lead_time_hours`. |
| **Đầu ra Silver** | `iceberg.ghn_analytics.order_events` & `iceberg.ghn_analytics.orders` | `order_events`: lịch sử chuyển trạng thái duy nhất theo `(order_code, status, updated_at, created_date)`. `orders`: đúng 1 dòng trạng thái mới nhất/hợp lệ nhất cho mỗi `(order_code, created_date)`. |
| **Đầu ra Gold** | `iceberg.ghn_analytics.delivery_kpis` | Tổng hợp KPI theo ngày (`total_orders`, `delivered_orders`, `returned_orders`, `failed_orders`, `avg_lead_time_hours`, `total_cod_amount`), **không chứa PII**. |

---

## 3. Thiết kế cốt lõi (Tại sao làm như vậy?)

### 3.1. Serverless Iceberg SQL thay cho Glue PySpark
Với sản lượng ~30.000 đơn/ngày (~1.250 bản ghi/giờ), chạy cụm Glue PySpark định kỳ tốn \$30–\$60/tháng cùng 2–3 phút khởi động container. Chuyển sang **Athena v3 `MERGE INTO` trực tiếp trên Apache Iceberg** kết hợp phân vùng (`created_date`) giúp mỗi lần merge chỉ quét vài chục MB → chi phí giảm xuống dưới **\$2/tháng**.

### 3.2. Tách biệt Bronze bất biến và Bronze Staging có thể dựng lại
- `iceberg.bronze_staging.ghn_events` chỉ lưu metadata bất biến + đường dẫn `raw_uri` (cột cuối) trỏ về `s3://warehouse/bronze_staging/raw/*.json` → không bao giờ mất dữ liệu gốc nếu công thức biến đổi thay đổi, và `raw_uri` được giữ xuyên suốt lên tận Silver (`order_events`, `orders`).
- `scripts/project_bronze_to_staging.py` đọc lại JSON từ `raw_uri`, tái sử dụng đúng hàm `_compute_delivery_attempt` và `PHASE_RANK` của Processor ([transformer.py](../../src/lambda/processor/transformer.py)) và dùng `MERGE INTO ... ON t.event_id = s.event_id` để đồng bộ **idempotent** sang `bronze_staging`.

### 3.3. Đồng bộ Two-Level State Machine và chống lỗi cardinality của Iceberg `MERGE`
1. **Bảo vệ trạng thái kết thúc & vòng lặp giao lại:** Trong `run_lakehouse_local.py` và `sql/03_merge_orders.sql`, chỉ 7 nhóm kết thúc (`delivered`, `returned`, `cancel`/`cancelled`, `exception`, `lost`, `damage`, `scrap`) có `is_terminal = true`. Trạng thái `delivery_fail` / `failed` **không phải terminal**, nhờ đó lần giao lại (`delivery_attempt = 2`) vẫn ghi đè hợp lệ lên lần giao lỗi (`delivery_attempt = 1`).
2. **Thứ tự ưu tiên chống lệch đồng hồ (clock skew):** `ROW_NUMBER()` luôn xếp hạng theo:
   ```sql
   ORDER BY is_terminal DESC, delivery_attempt DESC, phase_rank DESC, updated_at DESC
   ```
3. **Chống trùng lặp ngoài cửa sổ 5 phút của SQS FIFO:** Nếu cùng một sự kiện bị gửi lại sau hơn 5 phút, SQS cấp `MessageId` mới → sinh `event_id` mới trong `bronze_staging`. Ở bước `silver_order_events`, câu lệnh gom nhóm theo đúng khóa nghiệp vụ `GROUP BY order_code, status, updated_at, created_date` (chọn `min(event_id)`) giúp **1 target row chỉ khớp tối đa 1 source row**, không bao giờ văng lỗi Trino `One MERGE target table row matched more than one source row`.
4. **Giữ nguyên dữ liệu enrichment bằng `COALESCE`:** Khi callback cập nhật trạng thái bị thiếu `weight`, `cod_amount` hoặc `to_address`, lệnh `UPDATE SET weight = COALESCE(s.weight, t.weight)` đảm bảo không xóa mất thông tin đã biết trước đó.

---

## 4. Kịch bản chạy & Giải thích từng bước (Run-and-Explain)

> **Điều kiện trước khi chạy:** Đã bật `docker compose up -d` và chạy `python3 scripts/init_local_env.py`.

### Bước 1 — Khởi tạo toàn bộ schema & bảng Iceberg trên Trino

```bash
python3 scripts/init_lakehouse_local.py
```

- **Bên dưới hệ thống làm gì?** Đọc [sql/06_create_local_lakehouse.sql](../../sql/06_create_local_lakehouse.sql) và gửi từng lệnh `CREATE SCHEMA/TABLE IF NOT EXISTS` tới Trino (`http://localhost:8080/v1/statement`). Iceberg REST Catalog (`:8181`) đăng ký metadata vào SQLite catalog và trỏ thư mục lưu Parquet về MinIO (`s3://warehouse/`).
- **Kết quả kỳ vọng:**
  ```text
  [PASS] Local Iceberg schemas and tables initialized
    bronze_staging.normalized_orders
    ghn_analytics.delivery_kpis
    ghn_analytics.order_events
    ghn_analytics.orders
  ```

### Bước 2 — Nạp 1 đơn hàng mẫu qua luồng Webhook → SQS → Processor → MinIO Bronze

```bash
python3 scripts/smoke_local_pipeline.py --status delivered --minio
```

- **Bên dưới hệ thống làm gì?** Tạo 1 webhook mẫu trạng thái `delivered`, đẩy vào SQS FIFO LocalStack, gọi Processor ghi đồng thời vào DynamoDB `orders` và MinIO `warehouse` (lưu file `bronze_staging/raw/<event_date>_<ingest_time>_<event_id>.json` + `MERGE` 1 dòng vào `iceberg.bronze_staging.ghn_events`). Sau đó bắn lại bản tin trùng để kiểm chứng duplicate = 1.
- **Kết quả kỳ vọng:** Toàn bộ dòng `[PASS]` và kết thúc bằng `Smoke test PASSED for order DEMO-...`.

### Bước 3 — Chiếu dữ liệu từ Bronze sang Bronze Staging

```bash
python3 scripts/project_bronze_to_staging.py --date $(date -u +%F)
```

- **Bên dưới hệ thống làm gì?** Truy vấn `iceberg.bronze_staging.ghn_events`, tải từng JSON `raw_uri` từ MinIO `warehouse`, kiểm tra chất lượng dữ liệu (cách ly dòng lỗi vào `iceberg.bronze_staging.quarantine_records`), tính `delivery_attempt` (từ `log`), `phase_rank`, `lead_time_hours`, ép kiểu số sang `Decimal`, rồi `MERGE INTO iceberg.bronze_staging.normalized_orders` theo `event_id`.
- **Kết quả kỳ vọng:**
  ```text
  [PASS] Bronze projection complete: scanned=... projected=... skipped=0 for YYYY-MM-DD
  ```

### Bước 4 — Chạy `MERGE INTO` cập nhật tầng Silver và tổng hợp tầng Gold

```bash
python3 scripts/run_lakehouse_local.py --date $(date -u +%F) --gold
```

- **Bên dưới hệ thống làm gì?**
  1. `silver_order_events`: Ghi bổ sung các chuyển trạng thái mới vào `iceberg.ghn_analytics.order_events` (bỏ qua nếu đã tồn tại).
  2. `silver_orders`: Xếp hạng sự kiện theo Two-Level State Machine và `MERGE` có điều kiện vào `iceberg.ghn_analytics.orders`.
  3. `gold_kpis`: Xóa và tính lại idempotent chỉ số ngày đó (`total_orders`, `delivered_orders`, `returned_orders`, `failed_orders`, `avg_lead_time_hours`, `total_cod_amount`) vào `iceberg.ghn_analytics.delivery_kpis`.
- **Kết quả kỳ vọng:**
  ```text
  [PASS] Silver refresh complete for YYYY-MM-DD
  [PASS] Gold refresh complete for YYYY-MM-DD
  ```

### Bước 5 — Kiểm chứng trực tiếp dữ liệu trên Trino & kịch bản chạy lặp (Idempotency)

Chạy lại Bước 3 & Bước 4 lần thứ hai — số dòng trong `order_events`, `orders` và `delivery_kpis` **không bị nhân đôi**. Xác nhận bằng script tự động (hoặc truy vấn trực tiếp Trino):

```bash
# Kiểm tra toàn diện bằng script
python3 scripts/validate_lakehouse.py --order-code <MA_DON> --date $(date -u +%F)

# Truy vấn nhanh bảng Gold KPIs trực tiếp qua Trino HTTP API
curl -s -X POST http://localhost:8080/v1/statement \
  -H "X-Trino-User: local" \
  -d "SELECT created_date, total_orders, delivered_orders, returned_orders, failed_orders, avg_lead_time_hours, total_cod_amount FROM iceberg.ghn_analytics.delivery_kpis ORDER BY created_date DESC LIMIT 5"
```

### Bước 6 — Kịch bản Edge Case: Bắn lặp webhook qua tunnel & vượt cửa sổ dedup

Khi receiver (`serve_webhook_local.py`) và ngrok đang chạy:

```bash
python3 scripts/verify_webhook_replay.py
```

- **Chứng minh được điều gì?** Dù gửi cùng 1 đơn `REPLAY-TEST-001` nhiều lần (kể cả khi `bronze_staging` tích lũy nhiều `event_id` khác nhau qua nhiều lượt chạy cách nhau > 5 phút), tầng Silver vẫn giữ đúng `rows=1` cho cả `order_events` và `orders`, và Gold giữ đúng `rows=1` cho ngày đó.

---

## 5. Kiểm thử tự động (Unit & CDK Template Tests)

```bash
pytest tests/test_lakehouse_projection.py tests/test_analytics_stack.py -v
python3 scripts/demo_lakehouse_dataset.py --date 2026-11-30 --count 12
python3 scripts/run_lakehouse_local.py --maintain --retention 7d
```

## 6. Hiện trạng Local vs AWS

| Hạng mục | Môi trường Local (Docker) | Môi trường AWS (CDK) |
|---|---|---|
| **Object Storage** | MinIO (`warehouse` thống nhất cho `bronze_staging`, Silver & Gold) | S3 `CuratedBucket` + `AthenaResultsBucket` ([BaseStack](../../cdk/stacks/base_stack.py)) |
| **Catalog** | Iceberg REST Catalog (`:8181`) | AWS Glue Data Catalog `ghn_analytics` & `bronze_staging` ([AnalyticsStack](../../cdk/stacks/analytics_stack.py)) |
| **SQL Query Engine** | Trino 435 (`:8080`) | Amazon Athena Engine v3 Workgroup `ghn-analytics` |
| **Điều phối lịch chạy** | `run_lakehouse_local.py --date ... --gold` & `--maintain` | **Sẵn sàng deploy:** 2 AWS Step Functions (`LakehouseCurationStateMachine` chạy mỗi giờ tại `:15`, `LakehouseMaintenanceStateMachine` chạy `OPTIMIZE`/`VACUUM` lúc `02:00 ICT`) |

