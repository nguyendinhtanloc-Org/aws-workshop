# GHN Logistics Analytics Platform

Nền tảng thu thập, xử lý thời gian thực và phân tích dữ liệu vận đơn **Giao Hàng Nhanh (GHN)** trên AWS theo kiến trúc **Webhook-first + SQS FIFO + Serverless Apache Iceberg**.

---

## 1. Kiến trúc tổng quan

```mermaid
flowchart LR
  WH[GHN Webhook] --> APIGW[API Gateway / Local Receiver]
  APIGW --> RECV[Webhook Handler]
  RECV --> RAW[(S3 Raw)]
  RECV --> WATCH[(DynamoDB Watchlist)]
  RECV --> FIFO[("SQS FIFO")]
  FIFO --> PROC[Lambda Processor]
  PROC --> DDB[(DynamoDB Orders)]
  PROC --> DLQ[SQS DLQ]
  PROC --> BRZ[(Bronze JSON + Iceberg)]
  BRZ --> STG[(Iceberg Staging)]
  STG --> SIL[(Iceberg Silver)]
  SIL --> GOLD[(Iceberg Gold KPIs)]
  GOLD --> QS[Athena / QuickSight]
```

Mỗi tầng dữ liệu có **một vai trò duy nhất**:
- **S3 Raw**: Lưu trữ nguyên bản payload để đối chiếu và phục hồi (retention 30 ngày).
- **DynamoDB (`orders`, `watchlist`, `state`)**: Tra cứu trạng thái đơn thời gian thực, danh sách đơn mở cần đối soát và khóa phân tán (fencing lease).
- **SQS FIFO + DLQ**: Đảm bảo thứ tự sự kiện theo `order_code`, chống trùng trong cửa sổ 5 phút và giữ lại mọi bản ghi lỗi để replay.
- **Bronze → Staging → Silver → Gold (Apache Iceberg)**: Nguồn dữ liệu phân tích chuẩn hóa, áp dụng **Two-Level State Machine** (`is_terminal > delivery_attempt > phase_rank > updated_at`).

---

## 2. Cấu trúc thư mục

| Đường dẫn | Mục đích |
|---|---|
| `cdk/` | Hạ tầng AWS CDK (Python): `BaseStack`, `IngestionStack`, `ProcessingStack`, `AnalyticsStack`, `MonitoringStack`. |
| `src/lambda/ingestor/` | Nhận Webhook GHN, gọi GHN API, đăng ký Watchlist, làm mới Master Data và đối soát (Reconciler). |
| `src/lambda/processor/` | Tiêu thụ SQS FIFO, chuẩn hóa trạng thái, ghi idempotent vào DynamoDB và lưu Bronze Iceberg. |
| `src/glue/` | Thư viện kiểm tra chất lượng dữ liệu, phân vùng và schema dùng chung. |
| `src/shared/` | Client dùng chung giữa các runtime (ví dụ `trino_client.py`). |
| `sql/` | Bộ câu lệnh Iceberg DDL, `MERGE INTO` Silver/Gold, bảo trì `OPTIMIZE`/`VACUUM`, View che mờ PII và migration redaction. |
| `quicksight/` | Đặc tả Amazon QuickSight BI Dashboard và bộ truy vấn KPI không chứa PII (`kpi_queries.sql`). |
| `scripts/` | Công cụ khởi tạo local, chạy pipeline, giả lập chaos, bảo mật PII, kiểm tra Lakehouse/BI và vận hành. |
| `fixtures/` | Dữ liệu mẫu GHN đã khử thông tin nhạy cảm (PII) phục vụ kiểm thử hợp đồng dữ liệu. |
| `tests/` | Kiểm thử tích hợp (LocalStack/MinIO/Trino), kiểm thử Lakehouse và E2E. |
| `docs/` | Kiến trúc chi tiết, hợp đồng dữ liệu, hướng dẫn webhook local, runbook vận hành và các bản ghi quyết định (ADR). |

---

## 3. Bắt đầu nhanh (Quickstart)

### Bước 3.1 — Cài đặt môi trường Python & chạy Unit Test (không cần Docker/AWS)

```bash
python3 -m venv venv
source venv/bin/activate          # Windows PowerShell: .\venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

ruff check src cdk tests scripts  # kiểm tra code style & lint
pytest -m "not integration and not e2e"
python3 run_tests.py              # bộ chạy unit test độc lập chỉ dùng thư viện chuẩn
```

### Bước 3.2 — Chạy toàn bộ Pipeline ở Local (Docker)

Môi trường local dùng **LocalStack** (`:4566`), **MinIO** (`:9000` / console `:9001`), **Iceberg REST** (`:8181`) và **Trino** (`:8080`).

```bash
cp .env.example .env
docker compose up -d

# Khởi tạo bucket/bảng/queue trên LocalStack + MinIO, bảng Iceberg và danh mục Star Schema trên Trino
python3 scripts/init_local_env.py
python3 scripts/init_lakehouse_local.py
python3 scripts/sync_dimensions.py --target local
python3 scripts/validate_local_env.py

# Chạy smoke test tự động (Webhook giả -> SQS FIFO -> Processor -> DynamoDB + MinIO Bronze)
python3 scripts/smoke_local_pipeline.py --status delivered --minio

# Đẩy dữ liệu từ Bronze sang Staging -> Silver -> Gold trên Trino
python3 scripts/project_bronze_to_staging.py
python3 scripts/run_lakehouse_local.py --date $(date -u +%F) --gold
```

*(Tùy chọn)* Nếu muốn LocalStack tự động kích hoạt Processor dưới dạng Lambda container mỗi khi SQS FIFO có message:

```bash
python3 scripts/deploy_processor_local.py
```

### Bước 3.3 — Nhận Webhook qua Tunnel cố định (ngrok)

Khi cần test qua HTTP tunnel hoặc nối với **GHN Staging Portal**:
1. Đăng ký 1 static domain miễn phí trên [ngrok Dashboard](https://dashboard.ngrok.com/domains), chạy `ngrok config add-authtoken <TOKEN>`.
2. Điền `NGROK_DOMAIN=<ten-mien>.ngrok-free.dev` và `GHN_CALLBACK_SHARED_TOKEN` (tối thiểu 24 ký tự) vào `.env`.
3. Chạy ở 3 cửa sổ terminal:

```bash
# Terminal 1: bật HTTP webhook receiver (127.0.0.1:8000)
python3 scripts/serve_webhook_local.py

# Terminal 2: mở đường hầm cố định
ngrok http --url=<NGROK_DOMAIN> 8000

# Terminal 3: kiểm thử E2E replay từ tunnel -> Bronze -> Silver -> Gold
python3 scripts/verify_webhook_replay.py
```

Chi tiết nối với tài khoản GHN Staging thật xem tại [docs/local-webhook-guide.md](docs/local-webhook-guide.md).

---

## 4. Tra cứu nhanh các Script trong `scripts/`

| Nhóm | Script | Chức năng |
|---|---|---|
| **Khởi tạo** | `init_local_env.py` | Tạo S3, DynamoDB, SQS trên LocalStack và bucket trên MinIO. |
| | `init_lakehouse_local.py` | Chạy `sql/06_create_local_lakehouse.sql` tạo & migrate bảng Iceberg local qua Trino. |
| | `sync_dimensions.py` | Đồng bộ idempotent 3 bảng Star Schema (`dim_shops`, `dim_provinces`, `dim_services`) trên Local Trino hoặc AWS Athena. |
| **Triển khai** | `build_lambdas.py` | Đóng gói thư viện và mã nguồn cho Ingestor & Processor Lambda. |
| | `deploy_processor_local.py` | Triển khai Processor Lambda vào LocalStack gắn với SQS FIFO. |
| **Chạy dịch vụ** | `serve_webhook_local.py` | Chạy HTTP server nhận callback GHN tại `127.0.0.1:8000/webhook/ghn`. |
| | `run_processor_local.py` | Đọc message từ SQS FIFO và chạy Processor trực tiếp trên máy. |
| | `project_bronze_to_staging.py` | Đọc Bronze JSON + metadata từ MinIO nạp vào `iceberg.bronze_staging`. |
| | `run_lakehouse_local.py` | Chạy `MERGE INTO` cập nhật bảng Silver (`order_events`, `orders`) và Gold (`delivery_kpis`). |
| **Giả lập & Demo** | `demo_webhook.py` | Bắn nhanh 1 sự kiện webhook giả vào LocalStack (không cần internet/token). |
| | `demo_state_machine.py` | Minh họa trực quan Two-Level State Machine (giao lại lần 2, chống ghi đè). |
| | `demo_lakehouse_dataset.py` | Nạp bộ đơn mẫu đa trạng thái vào Bronze → Silver → Gold để demo nhanh. |
| | `generate_realistic_dataset.py` | Sinh bộ dữ liệu lịch sử 60 ngày (~13.600 đơn / ~30.000 events) đa shop, đa tuyến có mùa vụ & SLA. |
| | `simulate_webhook.py` | Bộ sinh đơn & bắn webhook đa shop (`--multi-shop`) kèm kịch bản lệch đồng hồ và sai thứ tự. |
| | `ghn_order_cli.py` | CLI hợp nhất (`create \| update \| cancel`) tạo, sửa, hủy đơn thật trên GHN Staging API. |
| **Kiểm tra** | `validate_local_env.py` | Kiểm tra sức khỏe toàn bộ container và tài nguyên local. |
| | `validate_lakehouse.py` | Kiểm tra tính đúng đắn dữ liệu từ Staging → Silver → Gold cho 1 mã đơn. |
| | `validate_contract_fixtures.py` | Kiểm tra cấu trúc JSON mẫu trong `fixtures/ghn/`. |
| | `smoke_local_pipeline.py` | Kiểm thử nhanh luồng Ingest → SQS → Processor → DynamoDB/Bronze. |
| | `verify_webhook_replay.py` | Kiểm thử E2E bắn lặp webhook qua tunnel và xác minh toàn bộ Lakehouse. |
| | `run_chaos_suite.py` | Chạy bộ 6 kịch bản Chaos Test (`TC-01` → `TC-06`) kiểm chứng bất biến toàn luồng. |
| | `reconcile_pipeline.py` | Đối soát số lượng, trạng thái và MD5 checksum xuyên suốt 3 lớp Source → DynamoDB → Iceberg. |
| | `verify_bi_kpis.py` | Kiểm chứng 7 KPI BI (gồm Shop Leaderboard, Route Heatmap, SLA %) trên 3 bảng Gold/`orders_masked`, quét 0 PII và xuất CSV/HTML. |
| | `inspect_local_data.py` | Xem trực tiếp dữ liệu đang lưu trong S3 Raw, DynamoDB và SQS LocalStack. |
| | `test_api.py` | Thăm dò chỉ đọc (read-only) các endpoint GHN bằng token trong `.env`. |
| **Bảo mật PII** | `scan_pii.py` | Quét tĩnh chống rò rỉ PII trong Gold SQL, BI SQL, fixtures và log Lambda. |
| | `redact_order.py` | Thực thi quyền được xóa (Right-to-be-Forgotten) trên DynamoDB & Iceberg (`--apply`). |
| **Vận hành AWS** | `validate_env.py` | Kiểm tra biến môi trường trước khi deploy AWS CDK. |
| | `replay_dlq.py` | Đẩy lại bản ghi lỗi từ DLQ về SQS FIFO (`--dry-run`) hoặc cách ly poison-pill sang S3 (`--quarantine`). |
| | `backfill.py` | Nạp bù dữ liệu lịch sử cho danh sách mã đơn chỉ định. |

---

## 5. Triển khai lên AWS (CDK)

```powershell
aws sts get-caller-identity
$env:AWS_DEFAULT_ACCOUNT = aws sts get-caller-identity --query Account --output text
$env:AWS_DEFAULT_REGION = "ap-southeast-1"
aws lambda get-account-settings --region ap-southeast-1 --query "AccountLimit"
python scripts/validate_env.py
python scripts/build_lambdas.py --arch arm64
Set-Location cdk
cdk.cmd synth --all --quiet -c "alert_email=<email>"
cdk.cmd diff -c "alert_email=<email>"
cdk.cmd deploy --all -c "alert_email=<email>"
Set-Location ..
```

Thay `<email>` bằng địa chỉ nhận cảnh báo và xác nhận subscription SNS sau khi deploy.
Cả hai nhóm lịch mặc định đều tắt. Nạp GHN API secret dạng JSON `{"token":"..."}`
qua Secrets Manager theo output `GhnApiSecretArn`. Cấu hình bên gửi theo
`WebhookSecretArn` và chế độ xác thực webhook. Dùng dữ liệu giả cho lần chạy thử.

CDK dùng chung S3 data bucket cho `raw/`, `bronze/`, `silver/` và `gold/`.
Kết quả truy vấn Athena có bucket riêng. Dùng output `DataBucketName` để khởi tạo
bảng Iceberg và view, rồi nạp danh mục trước khi bật lịch phân tích:

```bash
python scripts/init_lakehouse_local.py --env aws --bucket <DataBucketName>
python scripts/sync_dimensions.py --target athena
```

Sau khi chạy thử thủ công thành công, bật nhóm lịch cần dùng từ thư mục `cdk/`
bằng context `ingestion_schedules=true` và/hoặc `lakehouse_schedules=true`.
Giữ các context đã chọn, gồm `alert_email`, trong những lần deploy tiếp theo.

Chọn `APP_ENV=local` hoặc `APP_ENV=aws` trong `.env` để chạy các lệnh
khởi tạo và làm mới lakehouse. Tham số `--env` ghi đè giá trị trong `.env`.
Lệnh `python scripts/run_lakehouse_local.py --env aws --date YYYY-MM-DD --gold`
làm mới Silver/Gold từ dữ liệu staging đã có. Để chạy từ Raw trên AWS,
khởi chạy Step Functions từ output `CurationStateMachineArn`.

Khi nâng cấp môi trường AWS đã có bảng, kiểm tra vị trí bảng trước khi bật lịch.
Bucket Curated cũ có chính sách giữ lại. Dữ liệu Iceberg đang dùng vị trí cũ
cần được di chuyển bằng quy trình riêng. Lệnh khởi tạo báo lỗi khi bảng đã tồn
tại và trỏ sai đường dẫn.

Nạp token GHN vào AWS Secrets Manager trước lần chạy đầu tiên (không bao giờ lưu token thật trong Git):

```bash
aws secretsmanager put-secret-value \
  --secret-id ghn-analytics-dev-ingestion-ghn-api \
  --secret-string '{"token":"<GHN_API_TOKEN>"}'
```

---

## 6. Tài liệu chi tiết

- [docs/modules/README.md](docs/modules/README.md) — Hướng dẫn "vừa chạy vừa giải thích" chi tiết cho từng module của 5 thành viên.
- [docs/architecture.md](docs/architecture.md) — Luồng dữ liệu, State Machine, mô hình chi phí và phân tách stack.
- [docs/data-contracts.md](docs/data-contracts.md) — Ánh xạ trường dữ liệu giữa GHN API, Webhook, DynamoDB và Iceberg.
- [docs/local-webhook-guide.md](docs/local-webhook-guide.md) — Hướng dẫn kết nối GHN Staging Webhook về môi trường local.
- [docs/runbook.md](docs/runbook.md) — Quy trình vận hành, xử lý cảnh báo, DLQ replay và backfill.
- [docs/cleanup.md](docs/cleanup.md) — Hướng dẫn dọn dẹp triệt để tài nguyên AWS (`cdk destroy` + tài nguyên `RETAIN`) và Local Docker.
- [docs/submission/summary.md](docs/submission/summary.md) & [aws-architecture.drawio.xml](docs/submission/aws-architecture.drawio.xml) — Hồ sơ tóm tắt nhóm, sơ đồ kiến trúc AWS (draw.io) và [Video Demo End-to-End (Google Drive)](https://drive.google.com/file/d/1dhVB-bGcnkiNKpHfWtj2x_kJcyd5wAnU/view?usp=sharing).
- [docs/PROPOSAL.md](docs/PROPOSAL.md) & [docs/adr/](docs/adr/) — Hồ sơ thiết kế hệ thống và lịch sử quyết định kiến trúc.
- [CONTRIBUTING.md](CONTRIBUTING.md) — Quy tắc đặt tên file, nhánh, commit và tiêu chuẩn kiểm thử.
