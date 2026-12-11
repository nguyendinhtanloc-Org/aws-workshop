# Hướng dẫn nhận Webhook GHN Staging ở Môi trường Local

Tài liệu này hướng dẫn chi tiết cách mở đường hầm HTTPS cố định bằng **ngrok** để nhận sự kiện Webhook từ **GHN Staging** (hoặc công cụ kiểm thử replay) đi thẳng vào môi trường Docker local (**LocalStack + MinIO + Trino**).

---

## 1. Hợp đồng giao tiếp (Webhook Contract)

Theo tài liệu [GHN Order Status Callback](https://developer.ghn.dev/en/docs/webhook/callback-order-status):
- GHN gửi `POST` JSON chứa `OrderCode`, `Type` (`create`, `switch_status`, `update_weight`), `Time`, `Status`... tới URL HTTPS khai báo trên GHN Developer Portal.
- Vì payload callback thực tế của GHN thường **không kèm ngày tạo đơn (`CreatedDate`)**, khi bật `GHN_WEBHOOK_ENRICH_FROM_DETAIL=1` (mặc định trong `serve_webhook_local.py`), hệ thống sẽ tự gọi API `v2/shipping-order/detail` trên GHN Staging để lấy `created_date` chính xác.
- **Xác thực**: Khai báo custom header `X-GHN-Webhook-Token` trên GHN Portal khớp với biến `GHN_CALLBACK_SHARED_TOKEN` trong file `.env` (độ dài tối thiểu 24 ký tự).
- **Luồng lưu trữ khi hợp lệ (`HTTP 200`)**:
  1. Đăng ký mã đơn vào bảng DynamoDB Watchlist (`pk = #WATCH`, `sk = <OrderCode>`).
  2. Lưu gói JSON chuẩn hóa vào S3 Raw (`raw/webhook/YYYY-MM-DD/<OrderCode>_*.json`).
  3. Đẩy sự kiện vào hàng đợi **SQS FIFO** (`MessageGroupId = OrderCode`).

---

## 2. Chuẩn bị môi trường & Cấu hình `.env`

### Bước 2.1 — Khởi động Docker & khởi tạo tài nguyên

```bash
cp .env.example .env
docker compose up -d
pip install -r requirements-dev.txt

python3 scripts/init_local_env.py
python3 scripts/init_lakehouse_local.py
python3 scripts/validate_local_env.py
```

### Bước 2.2 — Cấu hình biến trong `.env`

Mở file `.env` (file này đã được `.gitignore`, tuyệt đối không commit lên Git) và cập nhật:

```dotenv
GHN_BASE_URL=https://dev-online-gateway.ghn.vn
GHN_API_TOKEN=<token_staging_cua_ban>
GHN_SHOP_ID=<shop_id_staging_cua_ban>
GHN_CALLBACK_SHARED_TOKEN=<chuoi_bi_mat_ngau_nhien_it_nhat_24_ky_tu>
NGROK_DOMAIN=<ten_mien_tinh_cua_ban>.ngrok-free.dev
```

> **Mẹo tìm `GHN_SHOP_ID`:** Nếu mới chỉ có `GHN_API_TOKEN`, điền token vào `.env` rồi chạy `python3 scripts/test_api.py --endpoint shops` để xem danh sách `ShopId` của tài khoản staging.

### Bước 2.3 — Cài đặt Authtoken & Static Domain cho ngrok (chỉ làm 1 lần)

`pyngrok` đã có sẵn trong `requirements-dev.txt` nên lệnh `ngrok` dùng được ngay trong `venv`:
1. Lấy **Authtoken** tại `https://dashboard.ngrok.com/get-started/your-authtoken`.
2. Nhận **1 domain tĩnh miễn phí** tại `https://dashboard.ngrok.com/domains` và điền vào `NGROK_DOMAIN` trong `.env`.
3. Lưu authtoken vào máy:
   ```bash
   ngrok config add-authtoken <AUTHTOKEN_CUA_BAN>
   ```

---

## 3. Khởi chạy Receiver & Đường hầm Tunnel

Mở 2 cửa sổ terminal song song:

```bash
# Terminal 1 — Chạy HTTP server nhận webhook tại 127.0.0.1:8000
python3 scripts/serve_webhook_local.py
```

```bash
# Terminal 2 — Mở đường hầm cố định trỏ vào cổng 8000
ngrok http --url=<NGROK_DOMAIN> 8000
```

> **Nguyên tắc bảo mật:** Chỉ mở tunnel cho cổng `8000` (route duy nhất là `/health` và `/webhook/ghn`). Không bao giờ forward cổng LocalStack (`4566`), MinIO (`9000`) hay Trino (`8080`) ra internet.

Kiểm tra nhanh kết nối ở Terminal 3:

```bash
curl -i -H "ngrok-skip-browser-warning: true" https://<NGROK_DOMAIN>/health
# Kỳ vọng: HTTP/2 200 {"status":"ok"}
```

---

## 4. Kiểm thử End-to-End (2 chế độ)

### Chế độ A — Kiểm thử Replay tự động toàn luồng (không cần tạo đơn GHN mới)

Chạy 1 lệnh duy nhất để bắn 2 bản tin webhook trùng nhau qua URL ngrok, tiêu thụ SQS, nạp Bronze → Staging → Silver → Gold và kiểm tra toàn bộ ràng buộc:

```bash
python3 scripts/verify_webhook_replay.py
```

### Chế độ B — Nhận Callback thật từ GHN Staging Portal

1. Đăng nhập **developer.ghn.dev** → **Webhook configuration** → tab **Order**.
2. Điền URL: `https://<NGROK_DOMAIN>/webhook/ghn`.
3. Thêm Custom Header: `X-GHN-Webhook-Token` = giá trị `GHN_CALLBACK_SHARED_TOKEN` trong `.env`.
4. Tích chọn quyền sự kiện `create`, `switch_status`, `update_weight` → Lưu cấu hình (portal có thể cần tối đa ~15 phút trong lần lưu đầu tiên).
5. Tạo 1 đơn hàng mẫu trên GHN Staging:
   ```bash
   python3 scripts/ghn_order_cli.py create --client-order-code STAGING-DEMO-001
   ```
6. Khi thấy log `order_code=<MA_DON> ... result=200` trên cửa sổ `serve_webhook_local.py`, chạy xử lý và kiểm tra dữ liệu:
   ```bash
   python3 scripts/inspect_local_data.py --order-code <MA_DON>
   python3 scripts/run_processor_local.py --max-messages 5
   python3 scripts/project_bronze_to_staging.py
   python3 scripts/run_lakehouse_local.py --date $(date -u +%F) --gold
   python3 scripts/validate_lakehouse.py --order-code <MA_DON> --date $(date -u +%F)
   ```
