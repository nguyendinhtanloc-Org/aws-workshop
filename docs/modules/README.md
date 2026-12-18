# Tài liệu chi tiết theo từng Module (`docs/modules/`)

Thư mục này chứa 5 tài liệu **"Vừa chạy vừa giải thích" (Run-and-Explain Walkthrough)** tương ứng với 5 domain độc lập của nhóm. Mỗi tài liệu đi theo đúng một cấu trúc chuẩn gồm 6 phần để giảng viên, thành viên mới hoặc người chấm bài có thể đọc đến đâu chạy lệnh kiểm chứng đến đó.

---

## Mục lục theo thứ tự luồng dữ liệu

| STT | Module | Thành viên phụ trách | Tài liệu |
|---:|---|---|---|
| 1 | **Ingestion, Local Harness, Webhook & Reconciliation** | Member 1 *(Nguyễn Tiến Đạt)* | [01-ingestion-webhook.md](01-ingestion-webhook.md) |
| 2 | **Real-time Serving, Processor & Two-Level State Machine** | Member 2 *(Đinh Hoàng Phương)* | [02-serving-state-machine.md](02-serving-state-machine.md) |
| 3 | **Data Lakehouse Core & Apache Iceberg (Trino / Athena)** | Member 3 *(Nguyễn Đình Tấn Lộc)* | [03-lakehouse-iceberg.md](03-lakehouse-iceberg.md) |
| 4 | **Data Security, PII Masking & Luật 91/2025/QH15** | Member 4 *(Nguyễn Vũ Minh)* | [04-security-compliance.md](04-security-compliance.md) |
| 5 | **Chaos Testing, Data Simulator & BI Analytics** | Member 5 *(Võ Minh Khôi)* | [05-chaos-testing-bi.md](05-chaos-testing-bi.md) |

---

## Cấu trúc chuẩn 6 mục cho mỗi file

1. **Tổng quan & Phạm vi phụ trách** — Bài toán giải quyết, thành viên phụ trách và danh sách file sở hữu.
2. **Đầu vào – Đầu ra (Contract)** — Ranh giới dữ liệu giữa các module.
3. **Thiết kế cốt lõi** — Giải thích các quyết định kỹ thuật trọng tâm.
4. **Kịch bản chạy & Giải thích từng bước (Walkthrough)** — Lệnh chạy + diễn giải cơ chế bên dưới + kết quả kỳ vọng (có ít nhất 1 kịch bản lỗi / edge case).
5. **Kiểm thử tự động** — Lệnh chạy unit test / integration test của riêng module.
6. **Hiện trạng Local vs AWS** — Đối chiếu môi trường Docker local với hạ tầng CDK trên AWS.

