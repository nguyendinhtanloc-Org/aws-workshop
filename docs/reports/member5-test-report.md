# Báo cáo Nghiệm thu Kiểm thử Hỗn loạn, Đối soát & BI (Member 5)

- **Phạm vi:** Module 05 — QA, Chaos Testing, Data Simulator, Reconciliation, Monitoring & BI Analytics
- **Môi trường kiểm chứng:** Local Docker Stack (`LocalStack 3.8.0` + `MinIO` + `Iceberg REST` + `Trino 435`, chi phí **$0**)
- **Ngày chạy kiểm chứng:** `2026-12-03`
- **Kết luận chung:** **ĐẠT 100%** — 6/6 Chaos Test Cases PASSED, 3-Layer Drift = `0.00%`, 4/4 BI KPIs hợp lệ, `0` rò rỉ PII.

---

## 1. Kết quả Bộ kiểm thử chất lượng mã nguồn (Static Analysis & Unit Tests)

| Công cụ / Bộ kiểm thử | Lệnh chạy | Kết quả |
|---|---|---|
| Lint (Ruff) | `ruff check src cdk tests scripts` | **PASS** (0 lỗi) |
| Typecheck (Mypy) | `mypy` trên `ingestor`, `processor`, `glue/lib`, `cdk`, `tests/` | **PASS** (0 lỗi) |
| Unit Tests (Pytest) | `pytest -m "not integration and not e2e"` | **PASS** (103 passed, 2 skipped do không cài Node.js local cho CDK jsii) |
| Standalone Runner | `python3 run_tests.py` | **PASS** (91 passed, 1 skipped) |

---

## 2. Kết quả Bộ sinh dữ liệu Chaos 10.000 đơn (`simulate_webhook.py`)

Lệnh kiểm chứng:
```bash
python3 scripts/simulate_webhook.py generate --output /tmp/10k_orders.jsonl
```

| Chỉ số | Kết quả thực tế | Tiêu chí nghiệm thu | Đánh giá |
|---|---:|---|---|
| Tổng số đơn hàng | `10,000` | `= 10,000` | **PASS** |
| Tổng số sự kiện webhook | `53,326` | Đủ lịch sử trạng thái | **PASS** |
| Phân bố luồng (`happy / retry / return / cancel`) | `7,107 / 1,434 / 967 / 492` | ~70% / 15% / 10% / 5% | **PASS** |
| Đơn lệch đồng hồ (`clock_skew_orders`) | `500` (5.0%) | `>= 500` | **PASS** |
| Đơn sai thứ tự (`out_of_order_orders`) | `666` (6.66%) | `>= 500` | **PASS** |

---

## 3. Kết quả Smoke Test & Bộ 6 Kịch bản Chaos Test (`TC-01` → `TC-06`)

### 3.1 Smoke Test Local (`smoke_local_pipeline.py --status delivered --minio`)
- `[PASS]` Local environment preflight (4 container healthy + S3/DynamoDB/SQS/MinIO/Trino)
- `[PASS]` Webhook → SQS FIFO → Lambda Processor → DynamoDB `orders`
- `[PASS]` Duplicate replay detection (`written=0, duplicates=1, failed=0`)
- `[PASS]` MinIO Bronze object archived

### 3.2 Bộ 6 Kịch bản Chaos Test (`python3 scripts/run_chaos_suite.py --date 2026-12-01 --tc01-count 8`)

| Mã TC | Kịch bản kiểm thử | Kết quả chi tiết thực tế | Trạng thái |
|---|---|---|---|
| **TC-01** | Đối soát nội dung & số lượng (MD5 + Zero Drift) | `orders=8, events=42`, `Count(Source=8, DDB=8, Iceberg=8)`, `MD5=0a2336395bae30194c004ad1414498e3`, `Drift=0.00%` | **PASS** |
| **TC-02** | Vòng lặp giao lại lần 2 (`retry_delivery`) | DynamoDB & Iceberg đều hội tụ `('delivered', is_terminal=True, delivery_attempt=2)` | **PASS** |
| **TC-03** | Chống Out-of-Order Stale (`delivered` 11:00 vs `delivering` 11:05) | Bản ghi cũ trả `duplicates=1, failed=0`, DLQ không tăng (`0 -> 0`), trạng thái `delivered` bất biến ở cả DDB và Iceberg | **PASS** |
| **TC-04** | Idempotent Event Log (`order_events` replay) | Chạy lặp MERGE giữ nguyên `49` dòng / `49` `event_id` duy nhất (0 bản ghi trùng) | **PASS** |
| **TC-05** | Tranh chấp Fencing Lease (`reconciler.acquire`) | `worker-A` thắng (`token=1`), `worker-B` bị chặn khi lease còn hạn, lấy được `token=2` sau khi hết hạn, `worker-A` zombie bị chặn bằng `ConditionalCheckFailedException` | **PASS** |
| **TC-06** | Nén tệp nhỏ Iceberg (`OPTIMIZE` + `expire_snapshots`) | Bảng thử nghiệm gộp `8 -> 1` file Parquet (`rows 8 -> 8`); bảng thật `order_events` `5 -> 1`, `orders` `5 -> 1`, `delivery_kpis` `3 -> 1` | **PASS** |

---

## 4. Kết quả Đối soát 3 lớp (`reconcile_pipeline.py`)

Lệnh chạy: `python3 scripts/reconcile_pipeline.py --date 2026-12-01 --json`

```json
{
  "passed": true,
  "counts": { "source": null, "dynamodb": 10, "iceberg": 10 },
  "checksums_md5": {
    "source": null,
    "dynamodb": "cf0d68d2b8299461a175fd8046c99afc",
    "iceberg": "cf0d68d2b8299461a175fd8046c99afc"
  },
  "drift_count": 0,
  "drift_pct": 0.0
}
```

---

## 5. Kết quả Kiểm chứng 4 KPI BI & Bảo mật PII (`verify_bi_kpis.py`)

Lệnh chạy:
```bash
python3 scripts/verify_bi_kpis.py \
  --export-dir /tmp/member5_bi_export \
  --export-html /tmp/member5_bi_dashboard.html
```

| Hạng mục | Nguồn dữ liệu | Số liệu kiểm chứng thực tế | Trạng thái |
|---|---|---|---|
| **KPI-1:** Daily Volume & FADR (%) | `delivery_kpis` | `2026-12-01`: 10 đơn, 6 giao thành công, FADR `37.5%`; `2026-12-02`: 2 đơn, FADR `100.0%` | **PASS** |
| **KPI-2:** Mature Cohort Return Rate (%) | `delivery_kpis` | `2026-12-01`: 2 hoàn / 10 mature cohort (`20.0%`); `2026-12-02`: `0.0%` | **PASS** |
| **KPI-3:** Avg Lead Time (Hours) | `delivery_kpis` | `2026-12-01`: `5.5` giờ; `2026-12-02`: `12.5` giờ | **PASS** |
| **KPI-4:** Shipping Fee & COD theo tỉnh | `orders_masked` | 5 dòng phân nhóm theo `created_date`, `to_province_id` (`201..204`), không đọc cột PII gốc | **PASS** |
| **Privacy Check (Luật 91/2025/QH15)** | `orders_masked` | `to_name_masked` dạng `K***`/`N***`, `to_phone_masked` dạng `098*****35`/`090*****00`, **`leaks = 0`** | **PASS** |

- File Dashboard HTML sẵn sàng in/lưu PDF (mở bằng trình duyệt → `Ctrl+P` → `Save as PDF`): `/tmp/member5_bi_dashboard.html`
- Các file CSV dữ liệu BI: `/tmp/member5_bi_export/kpi_1.csv` .. `kpi_4.csv`, `privacy_check.csv`

---

## 6. Kiểm chứng Hạ tầng Giám sát (`MonitoringStack`)

Xác minh qua [cdk/stacks/monitoring_stack.py](../../cdk/stacks/monitoring_stack.py) và [tests/test_monitoring_stack.py](../../tests/test_monitoring_stack.py):
- **CloudWatch Dashboard:** `GHN-Pipeline-Ops` (6 widget giám sát Webhook/Reconciler/MasterData, Processor invocations & errors, DynamoDB WCU, 3 DLQ depth, FIFO backlog).
- **6 CloudWatch Alarms gắn SNS `AlertTopic`:**
  1. `ProcessingDLQNotEmpty` (`> 0`)
  2. `IngestDLQNotEmpty` (`> 0`)
  3. `WebhookDLQNotEmpty` (`> 0`)
  4. `ProcessorErrors` (`>= 1`)
  5. `WebhookApi5xx` (`> 0`)
  6. `WebhookQueueOldestMessage` (`> 300s`)
- **Monthly Budget Alert:** giới hạn **$65 USD/tháng**, cảnh báo email ở ngưỡng **80%** chi phí thực tế.
- **Lưu ý CDK Synthesis:** `test_monitoring_stack_synthesizes_cloudformation_resources` tự động synth đầy đủ CloudFormation template trên CI GitHub Actions (có Node.js 22) và các máy có cài Node.js; không cần deploy lên AWS thật để kiểm chứng cấu trúc stack ($0 chi phí).
