# Hướng dẫn đóng góp (Contributing Guide)

Tài liệu này quy định quy trình làm việc, tiêu chuẩn mã nguồn và **quy ước đặt tên file** bắt buộc để giữ dự án gọn gàng khi nhiều thành viên cùng phát triển.

---

## 1. Trước khi bắt đầu

Đọc [docs/architecture.md](docs/architecture.md), [docs/data-contracts.md](docs/data-contracts.md) và các bản ghi quyết định trong [docs/adr/](docs/adr/) để nắm rõ ranh giới từng tầng dữ liệu trước khi thay đổi logic liên dịch vụ.

---

## 2. Quy ước đặt tên file & thư mục (Bắt buộc)

Không đặt tên file theo tên cá nhân (`member1_...`, `loc_...`), theo số bước/phase tạm thời (`phase4_...`, `phase54_...`), hoặc commit các file nháp kiểm thử (`*-payload.json`, `tmp*`).

### 2.1. Trong `scripts/` — Đặt theo `<động_từ>_<đối_tượng>.py` (`snake_case`)
- `init_*.py`: Khởi tạo hạ tầng, bucket, queue hoặc bảng lần đầu (`init_local_env.py`, `init_lakehouse_local.py`).
- `build_*.py` / `deploy_*.py`: Đóng gói và triển khai (`build_lambdas.py`, `deploy_processor_local.py`).
- `serve_*.py` / `run_*.py` / `project_*.py`: Khởi chạy server hoặc job xử lý dữ liệu (`serve_webhook_local.py`, `run_processor_local.py`, `run_lakehouse_local.py`, `project_bronze_to_staging.py`).
- `demo_*.py` / `simulate_*.py` / `*_demo_order.py`: Sinh dữ liệu giả lập hoặc thao tác đơn mẫu staging (`demo_webhook.py`, `demo_state_machine.py`, `simulate_webhook.py`, `create_demo_order.py`).
- `validate_*.py` / `verify_*.py` / `smoke_*.py` / `inspect_*.py`: Kiểm tra môi trường, kiểm thử luồng và quan sát dữ liệu (`validate_local_env.py`, `validate_lakehouse.py`, `smoke_local_pipeline.py`, `verify_webhook_replay.py`, `inspect_local_data.py`).

### 2.2. Trong `sql/` — Đặt theo `<số_thứ_tự_2_chữ_số>_<hành_động>_<đối_tượng>.sql`
- Ví dụ: `01_create_iceberg_tables.sql`, `02_merge_order_events.sql`, `06_create_local_lakehouse.sql`.

### 2.3. Trong `docs/` — Đặt theo `kebab-case.md`
- Tài liệu kỹ thuật dùng chữ thường nối bằng dấu gạch ngang: `architecture.md`, `data-contracts.md`, `local-webhook-guide.md`, `runbook.md`.
- Quyết định kiến trúc đặt tại `docs/adr/NNN-short-slug.md` (ví dụ: `004-webhook-first-over-polling.md`).

### 2.4. Trong `tests/` & `fixtures/`
- Unit test đặt cạnh package (`src/lambda/<pkg>/tests/test_<module>.py`) hoặc trong `tests/test_<chức_năng>.py`.
- Mọi payload JSON mẫu dùng lâu dài phải khử sạch PII và đặt trong `fixtures/ghn/`, không để ngoài thư mục gốc.

---

## 3. Quy trình nhánh & Commit

1. Tạo nhánh từ `develop`: `feat/<mô-tả-ngắn>`, `fix/<mô-tả-ngắn>`, `docs/<mô-tả-ngắn>`, hoặc `chore/<mô-tả-ngắn>`.
2. Viết commit theo chuẩn **Conventional Commits** (được kiểm tra tự động bởi `commitlint`):
   ```text
   <type>(<scope>): <mô tả ngắn gọn không dấu chấm cuối>
   ```
   - **Types:** `feat`, `fix`, `refactor`, `perf`, `chore`, `docs`, `test`, `data`, `revert`.
   - **Scopes:** `ingestor`, `processor`, `lakehouse`, `glue`, `infra`, `ci`, `monitoring`, `docs`.

---

## 4. Tiêu chuẩn kỹ thuật & Kiểm tra trước khi tạo PR

Chạy đầy đủ các lệnh kiểm tra giống hệt GitHub Actions CI trước khi mở Pull Request:

```bash
ruff check src cdk tests scripts
MYPYPATH=src/lambda/ingestor mypy src/lambda/ingestor --exclude tests
MYPYPATH=src/lambda/processor mypy src/lambda/processor --exclude tests
MYPYPATH=src/glue mypy src/glue/lib
MYPYPATH=cdk mypy cdk
pytest -m "not integration and not e2e"
python3 run_tests.py
```

### Definition of Done (DoD)
- [ ] `ruff`, `mypy`, `pytest` và `run_tests.py` đều pass 100%.
- [ ] Có unit test bao phủ logic mới và các nhánh lỗi (failure paths).
- [ ] Không chứa token, secret, thông tin cá nhân thật (PII) hay file tạm.
- [ ] Mọi tài nguyên AWS mới đều được khai báo trong `cdk/` (không tạo tay trên Console).
- [ ] Cập nhật `docs/architecture.md`, `docs/runbook.md` hoặc thêm ADR nếu thay đổi thiết kế/vận hành.
