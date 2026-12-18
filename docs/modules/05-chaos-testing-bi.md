# Module 05: Chaos Testing, Data Simulator & BI Analytics

- **Thành viên phụ trách:** Member 5 — Võ Minh Khôi *(QA, Chaos Testing & BI Engineer)*
- **Kiến trúc tham chiếu:** [docs/PROPOSAL.md](../PROPOSAL.md), [docs/TEAM_TIMELINE.md](../TEAM_TIMELINE.md)

---

## 1. Tổng quan & Phạm vi phụ trách

Module này xây dựng bộ sinh dữ liệu hỗn loạn (**Chaos Simulator** 10.000 đơn kèm các tình huống lệch đồng hồ, sự kiện đến sai thứ tự, giao lại nhiều lần), vận hành kiểm thử hộp đen đầu-cuối (E2E) và thiết kế các chỉ số KPI vận hành (**FADR, Return Rate, Lead Time, Daily Volume**) cho lớp BI / QuickSight.

### Danh sách mã nguồn sở hữu
- [scripts/simulate_webhook.py](../../scripts/simulate_webhook.py) — Bộ sinh 10.000 đơn hàng (70% happy path, 15% retry delivery, 10% return, 5% cancel; 5% lệch đồng hồ; >6% sai thứ tự) kèm ký HMAC.
- [scripts/run_chaos_suite.py](../../scripts/run_chaos_suite.py) — Bộ 6 kịch bản Chaos Test tự động (`TC-01` → `TC-06`: đối soát MD5, retry delivery lần 2, chống out-of-order stale, idempotent `order_events`, fencing lease contention, Iceberg compaction).
- [scripts/reconcile_pipeline.py](../../scripts/reconcile_pipeline.py) — Công cụ đối soát 3 lớp `Source ↔ DynamoDB ↔ Iceberg` (số lượng, trạng thái chuẩn hóa, MD5 và `% Drift`).
- [scripts/smoke_local_pipeline.py](../../scripts/smoke_local_pipeline.py) — Smoke test tự động đầu-cuối trên LocalStack + MinIO.
- [scripts/verify_webhook_replay.py](../../scripts/verify_webhook_replay.py) — Kiểm thử E2E bắn lặp webhook qua tunnel ngrok và xác minh toàn bộ Lakehouse.
- [scripts/verify_bi_kpis.py](../../scripts/verify_bi_kpis.py) — Xác minh 4 KPI BI và kiểm tra che mờ PII trên Trino local từ `quicksight/kpi_queries.sql`.
- [quicksight/README.md](../../quicksight/README.md) & [quicksight/kpi_queries.sql](../../quicksight/kpi_queries.sql) — Thiết kế Dashboard 4 KPI QuickSight, câu lệnh SQL chuẩn Athena/Trino và hướng dẫn triển khai.
- [tests/test_simulate_webhook.py](../../tests/test_simulate_webhook.py), [tests/test_chaos_and_bi.py](../../tests/test_chaos_and_bi.py) & [tests/test_monitoring_stack.py](../../tests/test_monitoring_stack.py) — Unit test cho generator 10k đơn, logic đối soát 3 lớp, rào chắn chống rò rỉ PII trên SQL BI và `MonitoringStack`.
- [docs/reports/member5-test-report.md](../reports/member5-test-report.md) — Báo cáo nghiệm thu tổng hợp kết quả 6 Chaos Tests, đối soát 3 lớp (`Drift = 0.00%`), 4 KPI BI không PII và kiểm chứng `MonitoringStack`.
- [run_tests.py](../../run_tests.py) — Bộ chạy unit test không cần thư viện ngoài.
- [cdk/stacks/monitoring_stack.py](../../cdk/stacks/monitoring_stack.py) — Dashboard vận hành CloudWatch, cảnh báo SNS và giới hạn ngân sách.

---

## 2. Đầu vào – Đầu ra (Contract)

- **Đầu vào:** Cấu hình kịch bản giả lập (số lượng đơn, tỷ lệ chaos) và các bảng Gold/Silver đã che mờ PII (`delivery_kpis`, `orders_masked`).
- **Đầu ra:**
  - Bộ dữ liệu JSONL kiểm thử tải/chaos và báo cáo `[PASS]` / `[FAIL]` cho từng bất biến (invariant) của pipeline.
  - Bộ 4 KPI cốt lõi cho dashboard BI: Tổng sản lượng đơn, Tỷ lệ giao thành công lần đầu (FADR), Tỷ lệ hoàn hàng (Return Rate) và Thời gian giao trung bình (Avg Lead Time).

---

## 3. Thiết kế cốt lõi

1. **Kiểm thử bất biến thay vì kiểm thử tĩnh:** Tập trung xác minh 4 bất biến quan trọng nhất của hệ thống: không mất bản ghi, không nhân đôi khi replay, đơn `delivered` bất biến trước tin cũ, và đơn giao lại lần 2 không bị chặn.
2. **Tách biệt dữ liệu BI khỏi PII:** Mọi biểu đồ BI đọc từ `delivery_kpis` và `orders_masked`, tuyệt đối không chạm cột PII gốc.

---

## 4. Kịch bản chạy & Giải thích từng bước (Walkthrough)

```bash
# Bước 1: Chạy toàn bộ unit test (cả pytest và standalone runner)
pytest -m "not integration and not e2e" -v
python3 run_tests.py -v

# Bước 2: Chạy smoke test tự động (Webhook -> SQS -> Processor -> DynamoDB + MinIO Bronze + Duplicate check)
python3 scripts/smoke_local_pipeline.py --status delivered --minio

# Bước 3: Chạy kiểm thử E2E replay qua tunnel ngrok -> Bronze -> Staging -> Silver -> Gold
python3 scripts/verify_webhook_replay.py

# Bước 4: Chạy bộ 6 kịch bản Chaos Test (TC-01 -> TC-06) trên LocalStack + MinIO + Trino
python3 scripts/run_chaos_suite.py --date 2026-12-01 --tc01-count 8

# Bước 5: Đối soát 3 lớp (Source <-> DynamoDB <-> Iceberg) và kiểm tra 4 KPI BI không PII
python3 scripts/reconcile_pipeline.py --date 2026-12-01
python3 scripts/verify_bi_kpis.py

# Bước 6: Sinh bộ dữ liệu chaos 10.000 đơn mẫu
python3 scripts/simulate_webhook.py generate --output /tmp/10k_orders.jsonl
```

> **Kịch bản lỗi cần trình bày:** Chạy bộ chaos có sự kiện đến ngược thứ tự (`out-of-order`) và lệch đồng hồ (`clock-skew`) để chứng minh hệ thống vẫn hội tụ về đúng trạng thái cuối cùng ở cả DynamoDB và Silver Iceberg.

---

## 5. Kiểm thử tự động

```bash
ruff check src cdk tests scripts
pytest -m "not integration and not e2e"
python3 run_tests.py
```

---

## 6. Hiện trạng Local vs AWS

- **Local:** Kiểm thử bằng `smoke_local_pipeline.py`, `verify_webhook_replay.py`, `simulate_webhook.py` và truy vấn KPI trên Trino.
- **AWS (CDK):** [MonitoringStack](../../cdk/stacks/monitoring_stack.py) đã triển khai CloudWatch Dashboard `GHN-Pipeline-Ops`, 6 Alarm (3 DLQ, `ProcessorErrors`, `WebhookApi5xx`, `WebhookQueueOldestMessage`) và Monthly Budget Alert.

