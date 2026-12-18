# Module 04: Data Security, PII Masking & Tuân thủ Luật 91/2025/QH15

- **Thành viên phụ trách:** Member 4 — Nguyễn Vũ Minh *(Data Governance, Security & Compliance Engineer)*
- **Kiến trúc tham chiếu:** [ADR 006](../adr/006-data-privacy-retention-under-law-91-2025.md)

---

## 1. Tổng quan & Phạm vi phụ trách

Module này đảm bảo toàn bộ nền tảng tuân thủ **Luật Bảo vệ dữ liệu cá nhân số 91/2025/QH15** và quy định lưu trữ chứng từ kế toán/bưu chính: mã hóa dữ liệu tại chỗ bằng **AWS KMS CMK**, quản lý vòng đời lưu trữ **S3 Lifecycle**, tách biệt quyền xem PII thông qua **Masking View** và quy trình **Right to be Forgotten (`REDACTED`)**.

### Danh sách mã nguồn sở hữu
- [docs/adr/006-data-privacy-retention-under-law-91-2025.md](../adr/006-data-privacy-retention-under-law-91-2025.md) — Đặc tả pháp lý và chính sách lưu trữ.
- [sql/05_create_masked_views.sql](../../sql/05_create_masked_views.sql) — View che mờ PII (`ghn_analytics.orders_masked`) cho nhóm BI/Analytics.
- [cdk/stacks/base_stack.py](../../cdk/stacks/base_stack.py) — Khai báo KMS CMK (`RawDataKey`, `CuratedDataKey`, bật `enable_key_rotation=True`), `BlockPublicAccess.BLOCK_ALL`, `enforce_ssl=True` và S3 Lifecycle Rules.
- [scripts/validate_contract_fixtures.py](../../scripts/validate_contract_fixtures.py) & [fixtures/ghn/](../../fixtures/ghn/) — Kiểm chứng dữ liệu mẫu không chứa PII thật.
- [scripts/redact_order.py](../../scripts/redact_order.py) — Redaction có dry-run cho DynamoDB và Iceberg.
- [scripts/scan_pii.py](../../scripts/scan_pii.py) — Guardrail tĩnh cho masked view, Gold, BI SQL, fixtures và log patterns.
- [docs/iam-role-matrix.md](../iam-role-matrix.md) — Contract quyền truy cập theo vai trò.

---

## 2. Đầu vào – Đầu ra (Contract)

- **Đầu vào:** Bảng `ghn_analytics.orders` chứa thông tin người nhận (`to_name`, `to_phone`, `to_address`).
- **Đầu ra:**
  - View `ghn_analytics.orders_masked`: che `to_name` thành `N***`, `to_phone` thành `090*****89`, ẩn hoàn toàn `to_address`, và giữ nguyên nhãn `'REDACTED'` sau khi xóa PII.
  - Bảng `ghn_analytics.delivery_kpis` (Gold): loại bỏ hoàn toàn các cột PII.

---

## 3. Thiết kế cốt lõi

1. **Mã hóa theo miền dữ liệu (Domain KMS CMK):** Tách riêng `RawDataKey` và `CuratedDataKey` có xoay khóa tự động hằng năm để có thể thu hồi quyền độc lập.
2. **Che mờ theo cột (Column-level Masking View):** Nhóm BI chỉ được cấp quyền `SELECT` trên `orders_masked` và `delivery_kpis`, không đọc trực tiếp bảng gốc `orders`.
3. **Quyền được xóa (`REDACTED`) trên Iceberg và DynamoDB:** Redact ba trường PII, đặt `is_redacted=true` và `redacted_at`. State machine và Iceberg MERGE giữ marker này khi event mới đến.

---

## 4. Kịch bản chạy & Giải thích từng bước (Walkthrough)

```bash
# Bước 1: Kiểm tra fixture và các bề mặt BI/log không rò rỉ PII
python3 scripts/validate_contract_fixtures.py
python3 scripts/scan_pii.py

# Bước 2: Tạo View che mờ PII trên Trino local (dựa trên sql/05_create_masked_views.sql)
curl -s -X POST http://localhost:8080/v1/statement \
  -H "X-Trino-User: local" \
  -d "CREATE OR REPLACE VIEW iceberg.ghn_analytics.orders_masked AS SELECT order_code, status, created_date, CASE WHEN to_name IS NULL OR to_name = 'REDACTED' THEN to_name ELSE CONCAT(SUBSTR(to_name, 1, 1), '***') END AS to_name_masked, CASE WHEN to_phone IS NULL OR to_phone = 'REDACTED' THEN to_phone ELSE CONCAT(SUBSTR(to_phone, 1, 3), '*****', SUBSTR(to_phone, 9, 2)) END AS to_phone_masked FROM iceberg.ghn_analytics.orders"

# Bước 3: Truy vấn View và xác nhận toàn bộ tên & SĐT đã được che dấu ***
curl -s -X POST http://localhost:8080/v1/statement \
  -H "X-Trino-User: local" \
  -d "SELECT order_code, to_name_masked, to_phone_masked FROM iceberg.ghn_analytics.orders_masked LIMIT 10"
```

> **Kịch bản Right-to-be-Forgotten cần trình bày:** Chạy `UPDATE iceberg.ghn_analytics.orders SET to_name='REDACTED', to_phone='REDACTED' WHERE order_code='<MA_DON>'`, sau đó query lại `orders_masked` để chứng minh view trả về `'REDACTED'` thay vì `R***` hay chuỗi cắt lỗi.

---

## 5. Kiểm thử tự động & Quét lộ bí mật

```bash
python3 scripts/validate_contract_fixtures.py
# Trong CI (.github/workflows/ci.yml): gitleaks detect --source . --verbose --redact
```

---

## 6. Hiện trạng Local vs AWS

- **Local:** Kiểm thử Masking View & `UPDATE REDACTED` trên Trino Iceberg; quét secret bằng `pre-commit` / `gitleaks`.
- **AWS (CDK):** [BaseStack](../../cdk/stacks/base_stack.py) có 2 KMS CMK xoay khóa tự động cho S3, cùng `BLOCK_ALL`, SSL bắt buộc, versioning và Lifecycle rules. DynamoDB/SQS dùng AWS-managed KMS encryption theo quyết định 2B.

