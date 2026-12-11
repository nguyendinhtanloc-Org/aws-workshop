# Hợp đồng dữ liệu GHN (Data Contracts)

Tài liệu này định nghĩa rõ ranh giới và ánh xạ trường dữ liệu giữa **GHN Open API**, **GHN Webhook Callback**, **tầng Serving (DynamoDB)** và **tầng Lakehouse (Bronze / Staging / Silver / Gold)**.

---

## 1. Ranh giới các nguồn & tầng dữ liệu

| Tầng / Nguồn | Nơi sinh ra / Xử lý | Vai trò chính | Lưu ý thực tế |
|---|---|---|---|
| **Order Detail** | GHN API `v2/shipping-order/detail` | Bản chụp đầy đủ thông tin đơn (dùng cho Reconciler & enrich `created_date`) | Chứa đầy đủ địa chỉ, khối lượng, mảng `log` lịch sử |
| **Webhook Callback** | GHN POST callback hoặc bộ giả lập | Tín hiệu sự kiện thời gian thực (`create`, `switch_status`, `update_weight`) | Thường dùng PascalCase (`OrderCode`, `Status`, `Time`) và thiếu `CreatedDate` |
| **Normalized Record** | `webhook_handler.parse_webhook_payload` / `normaliser.normalise_order` | Định dạng JSON nội bộ thống nhất trong S3 Raw, SQS FIFO và Bronze JSON | Bắt buộc có `order_code`, `status`, `created_at` |
| **DynamoDB Order** | `processor/transformer.py` + `ddb_writer.py` | Trạng thái hiện hành để tra cứu nhanh theo mã đơn | Chuẩn hóa số sang `Decimal`, bảo vệ bằng Two-Level State Machine |
| **Bronze Table** | `processor/bronze.py` → `iceberg.bronze_staging.ghn_events` | Lưu JSON gốc tại `s3://warehouse/bronze_staging/raw/*.json` và chỉ mục Parquet sự kiện bất biến có cột cuối `raw_uri` | Lưu metadata + mã kiểm toàn vẹn `raw_sha256` |
| **Bronze Quarantine** | `project_bronze_to_staging.py` / `bronze_projector.py` → `bronze_staging.quarantine_records` | Cách ly dòng sai kiểu dữ liệu, ngoài miền giá trị hoặc sai trạng thái trước khi vào Staging/Silver | Lưu `failed_rules`, `error_detail`, `raw_sha256` và cột cuối `raw_uri` |
| **Bronze Staging** | `scripts/project_bronze_to_staging.py` → `iceberg.bronze_staging.normalized_orders` | Phẳng hóa JSON Bronze, tính `delivery_attempt`, `phase_rank`, `lead_time_hours` | Đầu vào chuẩn cho các câu lệnh `MERGE INTO` tầng Silver |
| **Silver & Gold** | `sql/02`, `sql/03`, `scripts/run_lakehouse_local.py` | Lịch sử sự kiện (`order_events`), trạng thái đơn (`orders`) và KPI ngày (`delivery_kpis`) | Gold loại bỏ hoàn toàn PII; BI đọc đơn chi tiết qua `orders_masked` |

---

## 2. Bảng ánh xạ trường dữ liệu (Field Mapping)

| Trường nội bộ | Kiểu dữ liệu | Cho phép Null | Nguồn Order Detail | Nguồn Webhook Callback | Quy tắc biến đổi | Có PII? |
|---|---|---|---|---|---|---:|
| `order_code` | `varchar` | Không | `order_code` | `OrderCode` | Chuẩn hóa tên khóa sang `snake_case` | Không |
| `client_order_code` | `varchar` | Có | `client_order_code` | `ClientOrderCode` | Giữ nguyên | Không |
| `status` | `varchar` | Không | `status` | `Status` | Chuẩn hóa ở DynamoDB; giữ mã trạng thái ở Lakehouse để xét terminal chính xác | Không |
| `event_type` | `varchar` | Có | *(không có)* | `Type` | Ánh xạ từ callback (`create`, `switch_status`, `update_weight`) | Không |
| `created_at` | `timestamp with time zone` | Không | `created_date` | `CreatedDate` (hoặc enrich từ Order Detail) | Đổi sang UTC ISO-8601 | Không |
| `updated_at` | `timestamp with time zone` | Có | `updated_date` | `Time` | Đổi sang UTC; mặc định dùng `delivered_at` / `created_at` nếu vắng | Không |
| `delivered_at` | `timestamp with time zone` | Có | `finish_date` | `FinishDate` | Đổi sang UTC ISO-8601 | Không |
| `delivery_attempt` | `integer` | Không (sau transform) | Suy ra từ mảng `log` | Suy ra từ `log` (mặc định `1`) | `1 + số lần delivery_fail trước thời điểm sự kiện` | Không |
| `phase_rank` | `integer` | Không (sau transform) | Suy ra từ `status` | Suy ra từ `status` | Thứ bậc giai đoạn (`10` → `100`) | Không |
| `is_terminal` | `boolean` | Không (ở Silver/DDB) | Suy ra từ `status` | Suy ra từ `status` | `true` với 7 nhóm kết thúc (`delivered`, `returned`, `cancel`/`cancelled`, `exception`, `lost`, `damage`, `scrap`) | Không |
| `lead_time_hours` | `decimal(8,2)` | Có | Tính từ `finish_date - created_date` | Tính khi có `FinishDate` | Số giờ giao hàng làm tròn 2 chữ số thập phân | Không |
| `weight` | `decimal(12,2)` | Có | `weight` | `Weight` | Ép sang `Decimal` | Không |
| `shipping_fee` | `decimal(12,2)` | Có | `total_fee` / `shipping_fee` | `TotalFee` | Ép sang `Decimal` | Không |
| `cod_amount` | `decimal(12,2)` | Có | `cod_amount` | `CODAmount` | Ép sang `Decimal` (`0` được giữ nguyên là `0`, không biến thành `null`) | Không |
| `to_name` | `varchar` | Có | `to_name` | `ToName` | Che thành `N***` trong view `orders_masked` | **Có** |
| `to_phone` | `varchar` | Có | `to_phone` | `ToPhone` | Che thành `090*****89` trong view `orders_masked` | **Có** |
| `to_address` | `varchar` | Có | `to_address` | `ToAddress` | Ẩn khỏi view `orders_masked` và bảng Gold | **Có** |
| `is_redacted` | `boolean` | Không | *(pipeline metadata)* | *(pipeline metadata)* | `true` sau redaction; MERGE/serving không khôi phục PII | Không |
| `redacted_at` | `timestamp` | Có | *(pipeline metadata)* | *(pipeline metadata)* | Thời điểm redaction để audit | Không |
| `to_province_id` | `integer` | Có | `to_province_id` | *(thường vắng)* | Giữ nguyên số nguyên (không gộp `0` thành `null`) | Không |
| `to_district_id` | `integer` | Có | `to_district_id` | *(thường vắng)* | Giữ nguyên số nguyên | Không |

---

## 3. Quy tắc bảo mật dữ liệu mẫu (Fixtures & Logs)

1. Tuyệt đối không commit `GHN_API_TOKEN`, `GHN_CALLBACK_SHARED_TOKEN`, `NGROK` authtoken hay file `.env`.
2. Không lưu nguyên bản JSON trả về từ đơn hàng thật vào Git. Mọi dữ liệu mẫu trong `fixtures/ghn/` phải được làm sạch tên, số điện thoại, địa chỉ, tọa độ và mã nội bộ, sau đó kiểm tra qua `python3 scripts/validate_contract_fixtures.py`.
3. Tuân thủ chính sách che mờ và quyền xóa dữ liệu cá nhân (`REDACTED`) theo [ADR 006](adr/006-data-privacy-retention-under-law-91-2025.md) và [sql/05_create_masked_views.sql](../sql/05_create_masked_views.sql).
