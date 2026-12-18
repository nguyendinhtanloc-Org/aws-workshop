# Amazon QuickSight BI Dashboard Specification (Member 5)

Tài liệu thiết kế lớp BI vận hành cho nền tảng **GHN Enterprise Data Lakehouse**, kết nối trực tiếp tới **Amazon Athena Engine v3** (`ghn-analytics` workgroup) và có thể kiểm chứng số liệu cục bộ trên **Trino 435**.

---

## 1. Hợp đồng dữ liệu & Tuân thủ Luật 91/2025/QH15

- **Nguồn dữ liệu được phép dùng cho BI:**
  1. `ghn_analytics.delivery_kpis` *(Gold Iceberg — KPI tổng theo ngày, 0 PII)*
  2. `ghn_analytics.shop_daily_kpis` *(Gold Iceberg — KPI & SLA Compliance theo Shop & Ngành hàng, 0 PII)*
  3. `ghn_analytics.route_kpis` *(Gold Iceberg — KPI & SLA Compliance theo Tuyến tỉnh & Gói dịch vụ, 0 PII)*
  4. `ghn_analytics.orders_masked` *(Silver Masked View — che mờ `to_name_masked`, `to_phone_masked`, hỗ trợ `REDACTED`)*
- **Tuyệt đối không kết nối QuickSight vào bảng `ghn_analytics.orders` gốc.** Vai trò IAM của nhóm BI chỉ được cấp quyền `SELECT` trên 3 bảng Gold và `orders_masked`.

---

## 2. Layout Dashboard (Mockup & 4 Visual Cốt Lõi)

```text
+----------------------------------------------------------------------------------+
|  GHN OPERATIONS DASHBOARD      [Filter: Date Range]   [Filter: to_province_id]   |
+---------------------+---------------------+---------------------+----------------+
| KPI Card 1          | KPI Card 2          | KPI Card 3          | KPI Card 4     |
| Total Orders        | FADR (%)            | Return Rate (%)     | Avg Lead Time  |
| SUM(total_orders)   | AVG(fadr_pct)       | AVG(return_rate_pct)| AVG(lead_time) |
+---------------------+---------------------+---------------------+----------------+
| [Chart 1: Combo Bar + Line]               | [Chart 2: Line Chart]                |
| Daily Volume & First-Attempt Delivery %   | Mature Cohort Return Rate (%)        |
| X: created_date                           | X: created_date                      |
| Bars: total_orders, delivered_orders      | Line: return_rate_pct                |
| Line: fadr_pct (Target >= 90%)            | Tooltip: returned / mature_cohort    |
+-------------------------------------------+--------------------------------------+
| [Chart 3: Line / Trend Chart]             | [Chart 4: Stacked Bar / Pivot Table] |
| Avg Pick-to-Delivery Lead Time (Hours)    | Shipping Fee & COD by Province       |
| X: created_date                           | Group: to_province_id (orders_masked)|
| Y: avg_lead_time_hours                    | Values: total_shipping_fee,          |
| Ref line: 30-day rolling avg              |         total_cod_amount, orders     |
+-------------------------------------------+--------------------------------------+
```

### Định nghĩa công thức 7 KPI (khớp `sql/07`, `sql/09`, `sql/10` và `quicksight/kpi_queries.sql`)

| KPI | Nguồn | Công thức | Ngưỡng cảnh báo (Runbook) |
|---|---|---|---|
| **KPI-1: Daily Volume & FADR (%)** | `delivery_kpis` | `100.0 * first_attempt_delivered / NULLIF(first_attempt_completed, 0)` | `< 90%` cảnh báo vận hành |
| **KPI-2: Return Rate (%)** *(Mature Cohort)* | `delivery_kpis` | `100.0 * returned_orders / NULLIF(mature_cohort_orders, 0)` | `> 10%` cần phân tích theo tỉnh/shop |
| **KPI-3: Avg Lead Time (Hours)** | `delivery_kpis` | `AVG(lead_time_hours)` của đơn đã giao | `> 2x` trung bình 30 ngày |
| **KPI-4: Shipping Fee & COD theo tỉnh** | `route_kpis` | `SUM(total_shipping_fee)`, `SUM(total_cod_amount)` nhóm theo `created_date, to_province_id` | Không chứa PII (0 PII Gold table) |
| **KPI-5: Merchant Shop Leaderboard** | `shop_daily_kpis` | Xếp hạng Shop & Ngành hàng theo tổng đơn, FADR %, Return Rate %, SLA %, COD | Return Rate > 15% cần rà soát shop |
| **KPI-6: Route Performance Heatmap** | `route_kpis` | Top 20 tuyến `Origin → Destination` theo vùng Bắc/Trung/Nam, Lead Time & SLA % | SLA < 70% cần kiểm tra tuyến tắc nghẽn |
| **KPI-7: Service-Level SLA Breakdown** | `route_kpis` | `100.0 * SUM(sla_met_orders) / NULLIF(SUM(sla_evaluated_orders), 0)` theo gói dịch vụ & nội/liên miền | Đánh giá SLA từng gói dịch vụ |

---

## 3. Kiểm chứng số liệu BI tại Local (Trino + MinIO)

Trước khi dựng trên AWS QuickSight, chạy script xác minh tự động trên Trino local:

```bash
# 1. Nạp tập dữ liệu mẫu nhiều trạng thái (nếu chưa chạy Chaos Suite)
python3 scripts/demo_lakehouse_dataset.py --date 2026-12-01 --count 12

# 2. Tạo/cập nhật View orders_masked và chạy toàn bộ 7 KPI query + kiểm tra 0 rò rỉ PII
python3 scripts/verify_bi_kpis.py

# 3. (Tùy chọn) Xuất CSV và Dashboard HTML sẵn sàng lưu PDF (0$ chi phí AWS)
python3 scripts/verify_bi_kpis.py \
  --export-dir /tmp/member5_bi_export \
  --export-html /tmp/member5_bi_dashboard.html
```

---

## 4. Hướng dẫn triển khai Amazon QuickSight trên AWS

1. **Cấp quyền IAM cho QuickSight (dùng Custom Role do CDK tạo):**
   - Trong QuickSight → **Manage QuickSight → Security & permissions → IAM Role**, chọn `QuickSightBiRole` (ARN nằm ở output `QuickSightBiRoleArn` của stack `analytics`). Role này chỉ cấp quyền đọc 3 bảng Gold (`delivery_kpis`, `shop_daily_kpis`, `route_kpis`), `AthenaResultsBucket`, workgroup `ghn-analytics` và `kms:Decrypt` trên `CuratedDataKey` — chặn hoàn toàn bảng gốc `ghn_analytics.orders` và `raw_bucket`.
2. **Tạo Data Source:**
   - **Datasets → New dataset → Athena**.
   - Đặt tên `ghn-athena-v3`, chọn Athena Workgroup: **`ghn-analytics`** → bấm **Validate connection**.
3. **Tạo 3 Datasets Gold (chọn chế độ SPICE, lịch refresh hàng giờ sau Step Functions):**
   - Dataset 1: `ghn_analytics.delivery_kpis` (KPI-1, KPI-2, KPI-3 và KPI Cards).
   - Dataset 2: `ghn_analytics.shop_daily_kpis` (KPI-5 Merchant Shop Leaderboard & Avg SLA Compliance Card).
   - Dataset 3: `ghn_analytics.route_kpis` (KPI-4 Shipping Fee & COD theo tỉnh, KPI-6 Route Heatmap & KPI-7 Service-Level SLA Breakdown).
   - Đối chiếu bằng các câu SQL chuẩn trong [`quicksight/kpi_queries.sql`](kpi_queries.sql).
4. **Dựng Analysis & Filter:**
   - Tạo 4 KPI cards ở hàng trên và 4 biểu đồ theo layout mục 2.
   - Thêm 2 filter gắn vào tất cả visual: `created_date` (Date range) và `to_province_id` (Multi-select dropdown).
5. **Publish & Xuất PDF nghiệm thu:**
   - **Share → Publish dashboard** đặt tên `GHN-Logistics-Operations-BI`.
   - **Export → Export to PDF** để lưu bản nghiệm thu cuối kỳ.
