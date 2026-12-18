# FCAJ Group Project Summary — GHN Logistics Analytics Platform

## 1. Thông tin dự án (Project Overview)

- **Tên dự án:** GHN Logistics Analytics Platform — Serverless Dual-Path Data Lakehouse on AWS
- **Lĩnh vực / Use-case:** Data Engineering / Serverless Analytics / Event-Driven Logistics Pipeline
- **Repository mã nguồn:** [https://github.com/nguyendinhtanloc-Org/aws-workshop](https://github.com/nguyendinhtanloc-Org/aws-workshop)
- **Workshop Website (FCAJ):** [https://nguyendinhtanloc-org.github.io/ndtloc_fcaj/](https://nguyendinhtanloc-org.github.io/ndtloc_fcaj/) ([GitHub repo](https://github.com/nguyendinhtanloc-Org/ndtloc_fcaj))
- **Live Demo / Video Minh chứng:** [Xem Video Demo End-to-End trên AWS (Google Drive)](https://drive.google.com/file/d/1dhVB-bGcnkiNKpHfWtj2x_kJcyd5wAnU/view?usp=sharing)
- **Sơ đồ kiến trúc AWS (`.xml` & `.png`):** [aws-architecture.drawio.xml](aws-architecture.drawio.xml) | [aws-architecture.png](aws-architecture.png)

![GHN Logistics Analytics Platform — AWS Architecture](aws-architecture.png)

### Phân công nhóm (5 thành viên — Contract-Driven Independent Domains)

| Thành viên | Vai trò / Module phụ trách | Phạm vi chính |
|---|---|---|
| **Member 1** *(Nguyễn Tiến Đạt)* | Tech Lead & Webhook Ingestion | Docker local harness, API Gateway + HMAC-SHA256, Webhook Receiver Lambda, SQS FIFO, 03:00 AM Reconciliation Job |
| **Member 2** *(Đinh Hoàng Phương)* | Real-Time Serving & State Machine | Processor Lambda, 2-Level Hierarchical State Machine (`delivery_attempt`, `phase_rank`, `is_terminal`), DynamoDB Conditional Writes, Bronze Parquet dump |
| **Member 3** *(Nguyễn Đình Tấn Lộc)* | Data Lakehouse & Athena Iceberg | Apache Iceberg v2 DDL (`silver.order_events`, `silver.orders`, `gold.*`), Athena v3 Serverless `MERGE INTO`, Partition Pruning, AWS Step Functions (Hourly Curation & 02:00 AM `OPTIMIZE`/`VACUUM`) |
| **Member 4** *(Võ Minh Khôi)* | Data Governance, Security & Compliance | AWS KMS CMK, IAM Least Privilege Matrix, S3 Lifecycle, PII Masking Views & Redaction tuân thủ Luật 91/2025/QH15 |
| **Member 5** *(Nguyễn Vũ Minh)* | QA, Chaos Testing & BI | Webhook & 60-day multi-shop dataset simulator, 6-scenario Chaos Test Suite (`TC-01`..`TC-06`), Amazon QuickSight Dashboard |

---

## 2. Bài toán & Giải pháp (Problem Statement & Solution)

### Bài toán thực tế
Các doanh nghiệp E-commerce/Merchant xử lý **30.000+ đơn hàng/ngày** (60.000–90.000 đơn đang mở) qua Giao Hàng Nhanh (GHN) gặp 4 thách thức lớn:
1. **Không thể Polling API liên tục:** GHN không có API list-orders; polling định kỳ tốn 17–26 triệu calls/ngày, dễ dính rate-limit và tốn chi phí.
2. **Dữ liệu biến động & Out-of-order:** Mỗi đơn đổi trạng thái 5–7 lần, có vòng lặp giao lại (*delivering $\to$ delivery_fail $\to$ delivering lần 2*). Mạng shipper yếu khiến sự kiện cũ đến trễ dễ ghi đè ngược lên trạng thái đã kết thúc.
3. **Hai nhu cầu truy vấn trái ngược:** CSKH cần tra cứu 1 đơn tức thời (**<15ms**), trong khi quản lý cần báo cáo KPI phân tích (**FADR, Return Rate, OTDR, Lead Time**) cập nhật theo giờ.
4. **Chi phí & Bảo mật PII:** Duy trì cụm Spark 24/7 gây lãng phí ở quy mô ~1.250 đơn/giờ; dữ liệu vận đơn chứa PII (SĐT, tên, địa chỉ) cần che mờ trên tầng BI theo **Luật Bảo vệ Dữ liệu Cá nhân 91/2025/QH15**.

### Giải pháp Kiến trúc (Dual-Path Serverless Lakehouse)
- **Ingestion (Webhook-First + Reconciliation):** GHN đẩy Webhook về **API Gateway (HMAC-SHA256)** $\to$ **Webhook Receiver Lambda** ghi bản sao lưu **S3 Raw** và đẩy vào **SQS FIFO** (`MessageGroupId = order_code`). Lúc **03:00 AM**, **Reconciliation Lambda** quét đơn mở qua GHN API để bù 100% sự kiện rớt mạng từ mảng `log`.
- **Fast-Path Serving:** **Processor Lambda** chạy **State Machine 2 cấp**, ghi có điều kiện vào **DynamoDB** (<15ms lookup), cách ly bản ghi hỏng vào **SQS DLQ**, và đổ Parquet vào **S3 Bronze**.
- **Analytical Lakehouse:** **AWS Step Functions** điều phối **Amazon Athena v3 Serverless `MERGE INTO`** trực tiếp lên bảng **Apache Iceberg** (`silver.order_events`, `silver.orders`, `gold.delivery_kpis`, `gold.shop_daily_kpis`, `gold.route_kpis`), chạy `OPTIMIZE`/`VACUUM` tách riêng lúc **02:00 AM** tránh xung đột commit (OCC), và cấp quyền qua **Masking Views** cho **Amazon QuickSight**.

---

## 3. Dịch vụ AWS & Tuân thủ Well-Architected Framework

- **Operational Excellence:** 100% Infrastructure as Code bằng **AWS CDK (Python)** (5 stacks độc lập), CI/CD lint/typecheck/test, CloudWatch Alarms & SNS, Runbook xử lý sự cố ([docs/runbook.md](../runbook.md)).
- **Security:** Không hardcode credentials (**AWS Secrets Manager**), mã hóa At-Rest bằng **KMS CMK** có key rotation, **IAM Least Privilege** ([docs/iam-role-matrix.md](../iam-role-matrix.md)), che mờ PII qua SQL Masking Views & quy trình Redaction.
- **Reliability:** SQS FIFO chống nghẽn & giữ thứ tự theo đơn, SQS DLQ cách ly dữ liệu lỗi, Reconciliation 03:00 AM chống mất webhook, State Machine 2 cấp chống out-of-order.
- **Performance Efficiency:** Dual-path tách tải OLTP (DynamoDB <15ms) và OLAP (Athena v3 + Iceberg Partition Pruning <50MB scan/query).
- **Cost Optimization:** Chuyển từ Spark/Glue sang **Athena v3 Serverless MERGE** (tiết kiệm >90% chi phí compute), S3 Lifecycle (30 ngày Standard $\to$ Glacier), ARM64 Lambda, không dùng NAT Gateway.

---

## 4. Dự toán Chi phí (AWS Pricing Calculator) & Minh chứng Billing thực tế

- **Mô hình dự toán (`ap-southeast-1`, tải production 30.000 đơn/ngày):** Tham chiếu theo [AWS Pricing Calculator](https://calculator.aws/) — tổng ước tính **`~$40.30 / tháng`**.
- **Chi phí thực tế giai đoạn Staging & Demo (AWS Credits `$200.00`):** Toàn bộ quá trình triển khai 5 CDK stacks, chạy `6.68K` webhook, `3.901` đơn trên Iceberg & QuickSight chỉ tiêu tốn **`$1.24` ước tính** (còn **`$198.76`**, thực trả **`$0.00`** trên Cost Explorer across 19 services).

![AWS Credits Summary ($1.24 Used / $198.76 Remaining)](aws-console-cleanup-credits.jpg)
![AWS Cost Explorer ($0.00 Net Cost)](aws-console-cleanup-billing.png)

| Dịch vụ AWS | Quy cách ước tính (30k đơn/ngày) | Chi phí/tháng |
|---|---|---|
| API Gateway + Lambda (ARM64) | Webhook Receiver + Processor + Reconciliation | ~$1.20 |
| Amazon SQS FIFO + DLQ | Hàng đợi đệm đảm bảo thứ tự theo mã đơn | ~$0.40 |
| Amazon S3 | 10 GB Raw (Glacier lifecycle) + 20 GB Silver/Gold Iceberg | ~$1.20 |
| Amazon DynamoDB | On-Demand (~1M writes + 2M reads/tháng) | ~$2.50 |
| Amazon Athena v3 Serverless | `MERGE INTO` mỗi giờ (<50 MB scan) + truy vấn BI | ~$1.50 |
| Amazon QuickSight | 1 Author + Reader sessions | ~$29.00 |
| KMS, CloudWatch, Secrets Manager | 2 CMKs, log retention 14 ngày, Budget Alert | ~$4.50 |
| **Tổng cộng** | **End-to-End Serverless Lakehouse + BI** | **~$40.30 / tháng** |

---

## 5. Kiểm thử, Minh chứng AWS Console & Dọn dẹp tài nguyên

### Kết quả kiểm thử tự động
- **Unit & Integration Tests:** Pass toàn bộ test suite (`python3 run_tests.py` / `pytest`).
- **Chaos Test Suite (`TC-01` → `TC-06`):** Kiểm chứng FIFO sequencing, Retry delivery loop, Out-of-order stale rejection, Idempotent event log, Log array explosion, và Trino/Athena SQL parity ([docs/reports/member5-test-report.md](../reports/member5-test-report.md)).
- **PII & BI Verification:** Xác thực qua `scripts/scan_pii.py` và `scripts/verify_bi_kpis.py`.

### Minh chứng triển khai trên AWS Console
- **Ảnh 1 — AWS CloudFormation (5 CDK stacks `CREATE_COMPLETE` / `UPDATE_COMPLETE`):**
  ![AWS CloudFormation 5 Stacks](aws-console-cloudformation.png)
- **Ảnh 2 — Amazon SQS FIFO & DLQs (`WebhookQueue.fifo` & 0 messages trong toàn bộ DLQ):**
  ![Amazon SQS FIFO & DLQ](aws-console-ingestion.png)
- **Ảnh 3 — DynamoDB `Orders` table (`pk=ORDER#LYPB9X` khớp 100% với Athena Silver):**
  ![Amazon DynamoDB Orders Table](aws-console-dynamodb.png)
- **Ảnh 4 — AWS Step Functions (`LakehouseCurationStateMachine` chạy xanh 6 bước `Succeeded`):**
  ![AWS Step Functions Execution](aws-console-stepfunctions.png)
- **Ảnh 5 — Amazon Athena v3 query bảng Iceberg & View `orders_masked` (`2.12 KB` scanned trên 3.901 đơn, đa shop, `delivery_attempt` 1 & 2, che mờ PII `K***` / `098*****55`):**
  ![Amazon Athena v3 Iceberg & Masked View](aws-console-athena-iceberg.png)
- **Ảnh 6 — Amazon CloudWatch Alarms (12/12 `OK`) & Dashboard `GHN-Pipeline-Ops` (`6.68K` webhook invocations, `6.66K` processor runs, `0` errors):**
  ![Amazon CloudWatch Alarms](aws-console-cloudwatch-alarms.png)
  ![Amazon CloudWatch Dashboard GHN-Pipeline-Ops](aws-console-cloudwatch-dashboard.png)
- **Ảnh 7 — Amazon QuickSight Dashboard (`GHN LOGISTICS OPERATIONS & SLA ANALYTICS` — 3.901 đơn, 5 KPI Cards + 6 Charts/Heatmap/Leaderboard, 0 PII):**
  ![Amazon QuickSight Dashboard](aws-console-quicksight.png)

### Quy trình Dọn dẹp tài nguyên (Clean-up)
Xem hướng dẫn chi tiết từng lệnh (bao gồm `cdk destroy --all` và xóa toàn bộ tài nguyên `RemovalPolicy.RETAIN`) tại [docs/cleanup.md](../cleanup.md).
