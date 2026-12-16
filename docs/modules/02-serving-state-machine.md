# Module 02: Real-time Serving, Processor & Two-Level State Machine

- **Thành viên phụ trách:** Member 2 — Đinh Hoàng Phương *(Real-time Serving & State Machine Engineer)*
- **Kiến trúc tham chiếu:** [ADR 002](../adr/002-dynamodb-partition-key.md), [docs/architecture.md](../architecture.md)

---

## 1. Tổng quan & Phạm vi phụ trách

Module này tiêu thụ sự kiện vận đơn từ **SQS FIFO**, biến đổi sang định dạng chuẩn hóa (ép kiểu `Decimal`, tính `delivery_attempt`, `phase_rank`, `lead_time_hours`), ghi idempotent vào **DynamoDB Orders** theo **Two-Level State Machine** để phục vụ tra cứu thời gian thực `< 10ms`, đồng thời lưu trữ song song sự kiện sang MinIO Bronze.

### Danh sách mã nguồn sở hữu
- [src/lambda/processor/handler.py](../../src/lambda/processor/handler.py) — Entrypoint tiêu thụ SQS FIFO / S3 batch và điều phối DLQ.
- [src/lambda/processor/transformer.py](../../src/lambda/processor/transformer.py) — Ánh xạ 23 trạng thái GHN, phân loại 7 nhóm terminal, tính `delivery_attempt` từ mảng `log` và chuyển đổi `Decimal`.
- [src/lambda/processor/ddb_writer.py](../../src/lambda/processor/ddb_writer.py) — Ghi có điều kiện (Hierarchical `ConditionExpression`) vào DynamoDB.
- [scripts/demo_state_machine.py](../../scripts/demo_state_machine.py), [scripts/deploy_processor_local.py](../../scripts/deploy_processor_local.py), [scripts/run_processor_local.py](../../scripts/run_processor_local.py)
- [cdk/stacks/processing_stack.py](../../cdk/stacks/processing_stack.py)

---

## 2. Đầu vào – Đầu ra (Contract)

- **Đầu vào:** Bản tin SQS FIFO chứa đơn đã chuẩn hóa (`order_code`, `status`, `created_at`, `updated_at`, `log`, ...).
- **Đầu ra:**
  - DynamoDB `orders`: khóa chính `pk = ORDER#<order_code>`, `sk = YYYY-MM-DD` (theo `created_at`).
  - Bản ghi lỗi cấu trúc/ghi hỏng: retry qua SQS redrive sang `WebhookDLQ` / `ProcessingDLQ`.
  - Bản ghi trùng lặp/cũ (stale): trả về `WriteResult.DUPLICATE` (no-op), **không đẩy vào DLQ**.

---

## 3. Thiết kế cốt lõi

Thứ tự ưu tiên ghi đè trong [ddb_writer.py](../../src/lambda/processor/ddb_writer.py):
```text
is_terminal  >  delivery_attempt  >  phase_rank  >  updated_at
```
1. Đơn đã ở 1 trong 7 trạng thái kết thúc (`delivered`, `returned`, `cancel`/`cancelled`, `exception`, `lost`, `damage`, `scrap`) không bao giờ bị ghi đè.
2. Đơn giao thất bại lần 1 (`delivery_fail`, `attempt=1`) vẫn là non-terminal → lần giao lại (`delivering`, `attempt=2`) ghi đè hợp lệ.
3. Trong cùng 1 lượt giao, `phase_rank` chống lỗi lệch đồng hồ giữa các bước tuần tự.

---

## 4. Kịch bản chạy & Giải thích từng bước (Walkthrough)

```bash
# Bước 1: Chạy demo trực quan toàn bộ vòng đời 1 đơn hàng (giao lỗi lần 1 -> giao lại lần 2 -> delivered -> từ chối tin cũ)
python3 scripts/demo_state_machine.py

# Bước 2: Đóng gói và triển khai Processor Lambda lên LocalStack (tự nhận diện x86_64 / arm64)
python3 scripts/deploy_processor_local.py

# Bước 3: Hoặc chạy Processor trực tiếp kéo message từ SQS FIFO local
python3 scripts/run_processor_local.py --max-messages 10
```

> **Kịch bản lỗi cần trình bày:** Gửi bản tin `delivery_fail` cũ sau khi đơn đã `delivered` → `OrderWriter.put()` bắt `ConditionalCheckFailedException`, trả về `DUPLICATE` và **không làm tăng DLQ**; ngược lại JSON hỏng hoặc thiếu `order_code` sẽ bị từ chối và định tuyến sang DLQ.

---

## 5. Kiểm thử tự động

```bash
pytest src/lambda/processor/tests -v
pytest tests/test_local_deploy.py -v
```

---

## 6. Hiện trạng Local vs AWS

- **Local:** LocalStack DynamoDB + Processor Lambda container (`deploy_processor_local.py`) hoặc runner trực tiếp (`run_processor_local.py`).
- **AWS (CDK):** [ProcessingStack](../../cdk/stacks/processing_stack.py) cấu hình `Processor` Lambda (`batch_size=1` trên SQS FIFO), bảng DynamoDB On-Demand và `ProcessingDLQ`.

