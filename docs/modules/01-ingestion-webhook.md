# Module 01: Ingestion, Local Harness, Webhook & Reconciliation

- **Thành viên phụ trách:** Member 1 — Nguyễn Tiến Đạt *(Tech Lead & Webhook Ingestion)*
- **Kiến trúc tham chiếu:** [ADR 004](../adr/004-webhook-first-over-polling.md), [docs/local-webhook-guide.md](../local-webhook-guide.md)

---

## 1. Tổng quan & Phạm vi phụ trách

Module này xây dựng hạ tầng chạy thử ở local (`docker-compose.yml`), lớp tiếp nhận **GHN Webhook** (xác thực, chuẩn hóa, lưu S3 Raw, đăng ký Watchlist, đẩy SQS FIFO) và cơ chế **đối soát hằng ngày (Reconciler)** dùng khóa phân tán **Fencing Lease** để bù mọi sự kiện bị rớt.

### Danh sách mã nguồn sở hữu
- [docker-compose.yml](../../docker-compose.yml), [scripts/init_local_env.py](../../scripts/init_local_env.py), [scripts/validate_local_env.py](../../scripts/validate_local_env.py)
- [src/lambda/ingestor/webhook_handler.py](../../src/lambda/ingestor/webhook_handler.py), [reconciler.py](../../src/lambda/ingestor/reconciler.py), [watchlist.py](../../src/lambda/ingestor/watchlist.py), [ghn_client.py](../../src/lambda/ingestor/ghn_client.py), [normaliser.py](../../src/lambda/ingestor/normaliser.py), [validator.py](../../src/lambda/ingestor/validator.py), [handler.py](../../src/lambda/ingestor/handler.py)
- [scripts/serve_webhook_local.py](../../scripts/serve_webhook_local.py), [scripts/demo_webhook.py](../../scripts/demo_webhook.py), [scripts/inspect_local_data.py](../../scripts/inspect_local_data.py)
- [cdk/stacks/ingestion_stack.py](../../cdk/stacks/ingestion_stack.py) & [.github/workflows/ci.yml](../../.github/workflows/ci.yml)

---

## 2. Đầu vào – Đầu ra (Contract)

- **Đầu vào:** HTTP `POST /webhook/ghn` từ GHN (hoặc simulator), và API GHN `v2/shipping-order/detail` khi đối soát / enrich `created_date`.
- **Đầu ra:**
  - S3 Raw: `raw/webhook/YYYY-MM-DD/<order_code>_*.json` (và `raw/reconciliation/...`, `raw/master_data/...`).
  - DynamoDB Watchlist (`pk = #WATCH`, `sk = <order_code>`).
  - SQS FIFO (`MessageGroupId = order_code`, `MessageDeduplicationId = sha256(...)`).

---

## 3. Thiết kế cốt lõi

1. **Webhook-first + Daily Reconciliation:** Giảm độ trễ dữ liệu xuống dưới 5 giây thay vì poll liên tục 5 phút/lần gây lỗi 429.
2. **Fencing Lease (`#RECON`) + `business_hash`:** Chống 2 tiến trình Reconciler tranh chấp cùng 1 đơn hàng bằng điều kiện `expires_at < :now` + tăng đơn điệu `fencing_token`, và bỏ qua không ghi thừa khi hash dữ liệu không đổi.
3. **Bảo mật xác thực kép:** Hỗ trợ cả `hmac` (simulator/legacy) và `shared_token` (`X-GHN-Webhook-Token` khớp với GHN Developer Portal).

---

## 4. Kịch bản chạy & Giải thích từng bước (Walkthrough)

```bash
# Bước 1: Dựng hạ tầng Docker & khởi tạo S3, DynamoDB, SQS FIFO trên LocalStack
docker compose up -d
python3 scripts/init_local_env.py
python3 scripts/validate_local_env.py

# Bước 2: Gửi thử 1 webhook mẫu không cần token GHN và kiểm tra dữ liệu ở cả 3 nơi
python3 scripts/demo_webhook.py --status delivering
python3 scripts/inspect_local_data.py

# Bước 3 (Tùy chọn — Tunnel ngrok): Bật HTTP receiver và test endpoint /health + /webhook/ghn
python3 scripts/serve_webhook_local.py
# Ở terminal khác: ngrok http --url=<NGROK_DOMAIN> 8000
```

> **Kịch bản lỗi cần trình bày:** Gửi request sai token (`X-GHN-Webhook-Token: wrong`) trả `401 Unauthorized`; gửi JSON lỗi trả `400`; gửi quá `MAX_BODY_BYTES` trả `413`.

---

## 5. Kiểm thử tự động

```bash
pytest src/lambda/ingestor/tests -v
pytest tests/integration/test_local_ghn_receiver.py -v
```

---

## 6. Hiện trạng Local vs AWS

- **Local:** `serve_webhook_local.py` + `ngrok` + LocalStack (S3, DynamoDB, SQS FIFO).
- **AWS (CDK):** [IngestionStack](../../cdk/stacks/ingestion_stack.py) đã khai báo đầy đủ API Gateway, `WebhookReceiver`, `WebhookQueue.fifo` + `WebhookDLQ`, `Reconciler` (EventBridge 03:00 ICT) và `MasterData` (02:00 UTC).

