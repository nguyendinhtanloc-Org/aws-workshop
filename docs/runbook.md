# Sổ tay vận hành (Operations Runbook)

Tài liệu dành cho thành viên trực vận hành (on-call) hệ thống **GHN Logistics Analytics Platform**, bao gồm vị trí tài nguyên, cách xử lý cảnh báo và quy trình phục hồi sự cố.

---

## 1. Bản đồ tài nguyên trên AWS

| Thành phần | Nơi tra cứu |
|---|---|
| **Bảng điều khiển tổng hợp** | CloudWatch → Dashboards → `GHN-Pipeline-Ops` |
| **Kênh nhận cảnh báo** | SNS Topic xuất từ output `AlertTopicArn` của `MonitoringStack` |
| **Webhook Endpoint** | API Gateway URL xuất từ output `WebhookUrl` của `IngestionStack` |
| **Nhật ký Lambda (Logs)** | CloudWatch Logs của `WebhookReceiver`, `Reconciler`, `Ingestor` (Master Data) và `Processor` |
| **Hàng đợi sự kiện & lỗi** | SQS FIFO `WebhookQueue` cùng 3 DLQ (`WebhookDLQ`, `ProcessingDLQ`, `IngestDLQ`) |
| **Lưu trữ thô** | Bucket S3 xuất từ `RawBucketName` (`raw/webhook/`, `raw/reconciliation/`, `raw/master_data/`) |
| **Tra cứu thời gian thực** | DynamoDB `OrdersTableName` (`pk = ORDER#<code>`), `OrderWatchlistTableName` (`pk = #WATCH`) |
| **Kho phân tích Lakehouse** | AWS Glue Database `ghn_analytics` + Athena Workgroup `ghn-analytics` |

---

## 2. Quản lý khóa bí mật (Secrets Management)

Không lưu token thật trong kho mã nguồn. Sau khi triển khai CDK lần đầu (hoặc khi xoay vòng khóa), nạp giá trị vào AWS Secrets Manager:

```bash
# 1. Token gọi GHN Open API (dùng cho Master Data, Reconciler và Webhook Enrichment)
aws secretsmanager put-secret-value \
  --secret-id ghn-analytics-dev-ingestion-ghn-api \
  --secret-string '{"token":"<GHN_API_TOKEN>"}'

# 2. Khóa xác thực Webhook (HMAC secret hoặc Shared Token khớp với GHN Portal)
aws secretsmanager put-secret-value \
  --secret-id <WebhookSecretArn-hoac-Ten-Secret> \
  --secret-string '<WEBHOOK_SECRET_VALUE>'
```

---

## 3. Cơ chế Watchlist & Đối soát tự động (Reconciliation)

Vì GHN API không có endpoint liệt kê toàn bộ đơn hàng mà chỉ cho tra cứu theo từng `order_code`:
1. **Ghi danh (`#WATCH`)**: Mỗi khi `WebhookReceiver` nhận sự kiện mới (hoặc chạy `ghn_order_cli.py create`), mã đơn được ghi vào bảng Watchlist với `terminal = false`.
2. **Đối soát hằng ngày (`03:00 ICT`)**: EventBridge kích hoạt `Reconciler` (`reconciler.py`) quét các đơn có `terminal = false`:
   - Cấp khóa phân tán **Fencing Lease** (`pk = #RECON`, `sk = <order_code>`) trên bảng `ReconciliationState` để chống 2 tiến trình chạy đè nhau.
   - Gọi GHN Order Detail lấy trạng thái mới nhất, băm `business_hash` và đối chiếu với bảng DynamoDB `orders`.
   - Nếu phát hiện lệch (do rớt webhook trước đó), ghi bản sao vào `raw/reconciliation/` và đẩy sự kiện bù vào `WebhookQueue` (SQS FIFO).
   - Khi đơn đã đạt trạng thái kết thúc (`delivered`, `returned`, `cancel`, `exception`, `lost`, `damage`, `scrap`) và khớp với bảng Serving, đánh dấu `terminal = true` để ngừng gọi API ở các chu kỳ sau.

---

## 4. Xử lý các cảnh báo phổ biến (Incident Triage)

### 4.1. Cảnh báo `WebhookApi5xx` (API Gateway trả lỗi 5xx)
1. Kiểm tra CloudWatch Logs của hàm `WebhookReceiver`.
2. Nếu gặp `503 authentication not configured` / `authentication unavailable`: kiểm tra quyền đọc `WebhookSecret` và giá trị secret đã được nạp chưa.
3. Nếu gặp `503 order detail unavailable` (khi bật `GHN_WEBHOOK_ENRICH_FROM_DETAIL=1`): kiểm tra `GHN_SECRET_ARN`, `GHN_SHOP_ID` hoặc tình trạng GHN Gateway. GHN sẽ tự động gửi lại callback khi nhận mã 5xx.

### 4.2. Cảnh báo `ProcessingDLQNotEmpty` / `WebhookDLQNotEmpty` (Chính sách vòng đời dữ liệu lỗi)
1. **SLA xử lý:** On-call kiểm tra trong vòng **24 giờ** kể từ khi nhận cảnh báo SNS. **Tuyệt đối không xóa tay message trong DLQ** trước khi đọc nguyên nhân.
2. Chạy chế độ xem trước (`--dry-run`, tự động che PII) để đọc trường `reason` và nội dung đơn lỗi:
   ```bash
   python3 scripts/replay_dlq.py <DLQ_URL> --dry-run
   ```
3. Khắc phục nguyên nhân gốc (sửa quy tắc chuẩn hóa, cấp lại quyền DynamoDB/KMS...), sau đó đẩy lại vào hàng đợi SQS FIFO (**tối đa 3 lần replay**):
   ```bash
   python3 scripts/replay_dlq.py <DLQ_URL> --target-queue-url <WEBHOOK_FIFO_URL> --limit 100
   ```
   *(Sau khi replay, DynamoDB cập nhật tức thì `< 1s`; tầng Silver/Gold tự động tổng hợp ở lần chạy Step Functions kế tiếp lúc phút `:15`.)*
4. **Cách ly Poison-Pill (nếu sửa vẫn lỗi vĩnh viễn):** Dùng cờ `--quarantine` để archive bản ghi sang `s3://<raw>/raw/quarantine/YYYY-MM-DD/<message_id>.json` rồi mới xóa khỏi DLQ (tránh bị SQS tự xóa mất dấu sau 14 ngày). File quarantine tự theo lifecycle của `RawBucket` (**30 ngày nóng → Glacier → tự xóa sau 365 ngày**):
   ```bash
   python3 scripts/replay_dlq.py <DLQ_URL> --quarantine --bucket <RAW_BUCKET> --dry-run
   python3 scripts/replay_dlq.py <DLQ_URL> --quarantine --bucket <RAW_BUCKET>
   ```

### 4.2b. Dữ liệu lỗi bên trong Lakehouse (`bronze_staging.quarantine_records`) & Dọn Staging
- Các bản ghi lỗi JSON/schema bị `BronzeProjector` chặn sẽ nằm trong bảng **`bronze_staging.quarantine_records`** (kèm `violation_codes` và `raw_uri`).
- **Xử lý lại:** Không tự replay mù; dev đọc `violation_codes`, sửa parser/rule rồi chạy lại `BronzeProjector` cho ngày đó (hoặc lần chạy Step Functions kế tiếp lúc phút `:15`).
- **Vòng đời tự động dọn (02:00 ICT hằng ngày trong `LakehouseMaintenanceStateMachine`):**
  - `bronze_staging.normalized_orders`: tự động `DELETE` bản ghi > **7 ngày** + `OPTIMIZE`/`VACUUM`.
  - `bronze_staging.quarantine_records`: tự động `DELETE` bản ghi > **30 ngày** + `OPTIMIZE`/`VACUUM` (bản gốc vẫn còn trên S3 Raw Glacier 365 ngày).
  - Toàn bộ bảng Silver & Gold (`orders`, `order_events`, `delivery_kpis`, `shop_daily_kpis`, `route_kpis`): `OPTIMIZE` + `VACUUM` hằng ngày.

### 4.3. Cảnh báo `WebhookQueueOldestMessage > 300s` (Tồn đọng hàng đợi)
1. Kiểm tra cảnh báo `ProcessorErrors` và log của hàm `Processor`.
2. Trong SQS FIFO, một message lỗi liên tục trong cùng `MessageGroupId` (`order_code`) sẽ thử lại tối đa 5 lần trước khi sang `WebhookDLQ`, sau đó các sự kiện tiếp theo của đơn đó tự động lưu thông tiếp.

### 4.4. Kiểm tra nhanh chỉ số chất lượng giao hàng trên Athena
Mở Athena (workgroup `ghn-analytics`) và chạy truy vấn trên bảng Gold/Silver:

```sql
-- 1. Theo dõi KPI giao hàng 7 ngày gần nhất
SELECT created_date, total_orders, delivered_orders, returned_orders, failed_orders, avg_lead_time_hours
FROM ghn_analytics.delivery_kpis
WHERE created_date >= current_date - interval '7' day
ORDER BY created_date DESC;

-- 2. Phân tích tỷ lệ lỗi theo tỉnh/thành nhận hàng (dùng View đã che mờ PII)
SELECT to_province_id,
       count(*) AS total_orders,
       count_if(status IN ('delivery_fail', 'failed', 'exception', 'lost', 'damage', 'scrap')) AS failed_orders
FROM ghn_analytics.orders_masked
WHERE created_date >= current_date - interval '7' day
GROUP BY to_province_id
ORDER BY failed_orders DESC;
```

---

## 5. Vận hành thủ công (Backfill & Triển khai)

### 5.1. Nạp bù lịch sử cho danh sách mã đơn (`backfill.py`)

```bash
python3 scripts/backfill.py --days 7 --codes ORDER1,ORDER2 --dry-run
python3 scripts/backfill.py --days 7 --codes ORDER1,ORDER2
```

Raw objects older than 30 days are in Glacier. Restore them before replay/backfill;
standard retrieval can take several hours.

### 5.2. Quy trình redaction PII đã được phê duyệt

Chỉ chạy sau khi Security/Compliance xác nhận yêu cầu xóa hợp lệ. Lệnh mặc định
là dry-run; `--apply` mới ghi `REDACTED` vào DynamoDB và Iceberg. Chạy migration
`sql/08_add_redaction_columns.sql` một lần trước lần redaction đầu tiên.

```bash
python3 scripts/redact_order.py <order-code> --created-date YYYY-MM-DD
python3 scripts/redact_order.py <order-code> --created-date YYYY-MM-DD --apply
```

Redaction đặt `is_redacted=true` để webhook, reconciliation và Iceberg MERGE
không khôi phục PII sau đó. Không ghi PII vào log; giữ lại mã đơn, thời điểm và
kết quả thao tác để audit.

### 5.3. Kiểm tra trước và khi triển khai thay đổi CDK

```bash
ruff check src cdk tests scripts
MYPYPATH=src/lambda/ingestor mypy src/lambda/ingestor --exclude tests
MYPYPATH=src/lambda/processor mypy src/lambda/processor --exclude tests
MYPYPATH=src/glue mypy src/glue/lib
MYPYPATH=cdk mypy cdk
pytest -m "not integration and not e2e"

python3 scripts/validate_env.py
python3 scripts/build_lambdas.py
cdk diff --app "python cdk/app.py"
cdk deploy --all --app "python cdk/app.py"

# Khởi tạo / đồng bộ 3 bảng Dimension Star Schema trên AWS Athena ngay sau lần deploy đầu tiên
python3 scripts/sync_dimensions.py --target athena --workgroup ghn-analytics
```

Các bucket S3 (`Raw`, `Curated`), bảng DynamoDB và Secrets Manager đều đặt `RemovalPolicy.RETAIN` nên an toàn khi rollback CloudFormation.
