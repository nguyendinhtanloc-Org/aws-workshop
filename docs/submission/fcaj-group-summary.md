# GHN Logistics Analytics Platform — Serverless Dual-Path Data Lakehouse on AWS

- **Source Code Repository:** https://github.com/nguyendinhtanloc-Org/aws-workshop
- **Workshop Website:** https://nguyendinhtanloc-org.github.io/ndtloc_fcaj/
- **End-to-End Demo Video:** https://drive.google.com/file/d/1dhVB-bGcnkiNKpHfWtj2x_kJcyd5wAnU/view?usp=sharing
- **AWS Region:** `ap-southeast-1` (Singapore)
- **Team Members (5 Members):**
  1. **Nguyễn Tiến Đạt** — Member 1: Tech Lead & Webhook Ingestion
  2. **Đinh Hoàng Phương** — Member 2: Real-Time Serving & State Machine
  3. **Nguyễn Đình Tấn Lộc** — Member 3: Data Lakehouse & Athena Iceberg
  4. **Nguyễn Vũ Minh** — Member 4: Data Governance, Security & Compliance
  5. **Võ Minh Khôi** — Member 5: QA, Chaos Testing & BI

---

## 1. Problem Statement

Mid-to-large E-commerce merchants and retail integrators shipping **30,000+ orders/day** (with **60,000–90,000 concurrent open orders**) through Giao Hàng Nhanh (GHN) face four critical data engineering challenges:

1. **API Polling Bottleneck & Rate-Limiting:** GHN does not provide a `list-orders` endpoint; querying order status requires calling `POST /shipping-order/detail` per `order_code`. Naive 5-minute polling across 60k–90k open orders generates **17–26 million API calls/day** (~200–300 calls/sec), causing severe costs and `429 Too Many Requests` throttling.
2. **Mutable Lifecycle & Out-of-Order Events:** Each shipment transitions 5–7 times (`ready_to_pick` → `picking` → `storing` → `delivering` → `delivered`) and includes valid retry loops (`delivering` attempt 1 → `delivery_fail` → `delivering` attempt 2). Network delays or courier clock skew cause stale events to arrive late and overwrite terminal states if handled naively.
3. **Conflicting Serving vs. Analytical Workloads:** Customer support requires **sub-15ms single-order point lookups** (`< 5s` freshness), while operations managers require **hourly analytical KPI dashboards** (First-Attempt Delivery Rate, Return Rate, On-Time Delivery Rate, Pick-to-Delivery Lead Time) without overloading the operational database.
4. **Compute Cost & Personal Data Compliance:** Running scheduled Spark/Glue clusters hourly at ~1,250 orders/hour wastes `$30–$60/month`. Meanwhile, shipping records contain sensitive PII (recipient phone, name, address) that must be masked for BI consumers while retaining legal shipping records under **Vietnam Personal Data Protection Law 91/2025/QH15**.

---

## 2. Proposed Solution

We designed and implemented a **Serverless Dual-Path Data Lakehouse** on AWS using **AWS CDK (Python)** across 5 modular stacks (`base`, `ingestion`, `processing`, `analytics`, `monitoring`):

- **Webhook-First Ingestion + Daily Reconciliation:** Replace high-frequency polling with event-driven GHN Webhooks authenticated via **HMAC-SHA256**, buffered through **Amazon SQS FIFO** (`MessageGroupId = order_code`) for per-order sequencing. A daily **03:00 AM Reconciliation Lambda** polls only open orders from a DynamoDB Watchlist and explodes GHN's historical `log` array to recover 100% of network-dropped webhooks.
- **Fast-Path Operational Serving (`< 15 ms`):** A **Processor Lambda** applies a **Two-Level Hierarchical State Machine** (`is_terminal > delivery_attempt > phase_rank > updated_at`) with **DynamoDB Conditional Writes**, making terminal states immutable while cleanly supporting retry delivery attempts. Malformed payloads are isolated into **SQS DLQ**.
- **Serverless Apache Iceberg Lakehouse (Athena v3):** Instead of scheduled Glue PySpark clusters, **AWS Step Functions** orchestrates **Amazon Athena Engine v3** to execute native serverless **`MERGE INTO`** directly on **Apache Iceberg v2** tables (`silver.order_events`, `silver.orders`, `gold.delivery_kpis`, `gold.shop_daily_kpis`, `gold.route_kpis`) with 14-day rolling Partition Pruning. Compaction (`OPTIMIZE BIN_PACK`) and snapshot expiration (`VACUUM`) run in a separate **02:00 AM Maintenance State Machine** to eliminate Iceberg OCC commit conflicts.
- **Privacy-by-Design (Law 91/2025/QH15):** All storage is encrypted at rest with **AWS KMS CMK**, BI accesses zero-PII Gold tables and SQL **Masking Views** (`ghn_analytics.orders_masked`: `K***`, `098*****55`), and approved erasure requests redact PII in-place across DynamoDB and Iceberg while S3 Raw auto-expires via S3 Lifecycle.

---

## 3. End-to-End Workflow

1. **Event Capture:** GHN pushes webhook events (`create`, `switch_status`, `update_weight`) over HTTPS to **Amazon API Gateway**.
2. **Authentication & Durable Backup:** **Webhook Receiver Lambda (ARM64)** verifies the **HMAC-SHA256** signature using secrets from **AWS Secrets Manager**, writes the immutable raw JSON envelope to **Amazon S3 Raw (`raw/`)**, and enqueues the normalized event into **Amazon SQS FIFO** (`MessageGroupId = order_code`).
3. **Missed-Event Recovery (03:00 AM):** **Amazon EventBridge** triggers **Reconciliation Lambda**, which reads open orders from **DynamoDB Watchlist**, calls GHN's detail API, and backfills any missed transitions into **SQS FIFO**.
4. **Real-Time State Machine & Dual-Path Split:** **Processor Lambda** consumes messages from **SQS FIFO**, validates schemas (routing only malformed JSON to **SQS DLQ**), computes `delivery_attempt` and `phase_rank`, performs an idempotent conditional put to **Amazon DynamoDB (`Orders` table, `pk = ORDER#<code>`)** for `< 15 ms` lookups, and writes analytical records to **S3 Bronze**.
5. **Hourly Lakehouse Curation:** **EventBridge** triggers **`LakehouseCurationStateMachine` (Step Functions)** to run 6 sequential steps:
   `ProjectRawToStaging` (Lambda) → `MergeOrderEvents` (Athena `MERGE INTO` append-only event log) → `MergeOrders` (Athena pre-dedup `ROW_NUMBER()` + `MERGE INTO` current state) → `RefreshGoldKpis` → `RefreshShopDailyKpis` → `RefreshRouteKpis`.
6. **Nightly Lakehouse Maintenance (02:00 AM):** **`LakehouseMaintenanceStateMachine`** prunes staging buffers and runs `OPTIMIZE REWRITE DATA USING BIN_PACK` + `VACUUM` on Iceberg tables outside hourly merge windows.
7. **BI Consumption & Observability:** **Amazon QuickSight** queries zero-PII Gold marts and `ghn_analytics.orders_masked` via a least-privilege IAM role. **Amazon CloudWatch** tracks logs, metrics, the `GHN-Pipeline-Ops` dashboard, and 12 alarms wired to **Amazon SNS** email alerts.

---

## 4. AWS Service Responsibilities

| AWS Service | Layer | Responsibility |
|---|---|---|
| **Amazon API Gateway** | Ingestion | Public HTTPS webhook endpoint receiving GHN callbacks |
| **AWS Lambda (ARM64)** | Ingestion / Serving / Analytics | Runs Webhook Receiver, 03:00 AM Reconciler, SQS FIFO Processor (State Machine), and Bronze Projector |
| **Amazon SQS (FIFO + DLQ)** | Ingestion / Serving | Guarantees per-order strict sequencing (`MessageGroupId = order_code`), absorbs traffic bursts, and isolates malformed payloads |
| **Amazon EventBridge** | Orchestration | Schedules 03:00 AM Reconciliation, hourly Curation, and 02:00 AM Iceberg Maintenance |
| **Amazon DynamoDB** | Fast-Path Serving | Sub-15ms single-order lookup (`Orders`), open-order tracking (`Watchlist`), and reconciliation state (`ReconciliationState`) |
| **Amazon S3** | Storage / Data Lake | Stores Raw JSON (`raw/`, 30d Standard → Glacier → 365d expiry), Bronze staging, and Apache Iceberg v2 Silver/Gold Parquet files |
| **AWS Glue Data Catalog** | Metadata | Central Iceberg v2 catalog for `bronze_staging` and `ghn_analytics` (8 tables + 1 masked view) |
| **Amazon Athena Engine v3** | Analytical Compute | Serverless SQL engine executing Iceberg `MERGE INTO`, Gold KPI refreshes, `OPTIMIZE`, `VACUUM`, and BI queries (`10 GB` scan cutoff) |
| **AWS Step Functions** | Orchestration | Runs sequential Curation (6 steps) and Maintenance workflows with zero Iceberg OCC conflicts |
| **Amazon QuickSight** | BI & Visualization | Executive dashboard displaying 5 KPI summary cards and 6 operational charts/heatmaps/leaderboards with zero PII |
| **AWS KMS (CMK)** | Security | Customer-managed keys with annual rotation encrypting S3, DynamoDB, and SQS at rest |
| **AWS Secrets Manager** | Security | Securely stores GHN API tokens and Webhook HMAC secrets (zero hardcoded credentials) |
| **AWS IAM** | Security | Least-privilege execution roles per Lambda, Step Functions, and QuickSight Gold read-only access |
| **Amazon CloudWatch & SNS** | Observability | Centralized logs (14-day retention), `GHN-Pipeline-Ops` dashboard, 12 alarms (5xx, DLQ, Step Functions failures), and email/budget alerts |
| **AWS CDK (Python)** | Infrastructure as Code | Reproducibly provisions all 5 stacks (`base`, `ingestion`, `processing`, `analytics`, `monitoring`) |

---

## 5. Additional (Optional)

### AWS Well-Architected Framework Highlights
- **Operational Excellence:** 100% IaC via AWS CDK, local Docker parity harness (**Trino 435 + MinIO + Iceberg REST + LocalStack**), CI linting/typechecking/tests, operations runbook (`docs/runbook.md`), and full resource clean-up guide (`docs/cleanup.md`).
- **Security & Compliance (Law 91/2025/QH15):** KMS CMKs, Secrets Manager, IAM Role Matrix (`docs/iam-role-matrix.md`), SQL PII Masking View (`orders_masked`), automated PII leak scanner (`scripts/scan_pii.py`), and row-level redaction script (`scripts/redact_order.py`).
- **Reliability & Verification:** Validated with 69+ offline unit tests, 6 Chaos Test scenarios (`TC-01` → `TC-06` covering FIFO ordering, retry loops, out-of-order stale rejection, idempotency, log explosion, and Trino/Athena parity), and live AWS staging verification (`6.68K` webhook invocations, `6.66K` processor runs with `0` errors, `3,901` multi-shop orders across 8 shops, `2.12 KB` Athena query scan, 12/12 CloudWatch alarms `OK`).

### Resource Clean-up
All 5 CDK stacks were cleanly torn down (`cdk destroy --all`) followed by explicit removal of `RemovalPolicy.RETAIN` resources (S3 versioned buckets, DynamoDB tables, SQS DLQs, Secrets Manager, scheduled KMS CMK deletion, Glue DB, and CloudWatch Log Groups), verified at `$0.00` ongoing cost.

---

## 6. Cost

### Production Monthly Cost Estimation (`ap-southeast-1`, 30,000 Orders/Day)
Estimated via [AWS Pricing Calculator](https://calculator.aws/) for full end-to-end production load:

| AWS Service | Estimated Load & Specification | Monthly Cost (USD) |
|---|---|---|
| **API Gateway + Lambda (ARM64)** | Webhook Receiver (~100k–300k req/mo) + Processor + Reconciler | ~$1.20 |
| **Amazon SQS (FIFO + DLQ)** | Per-order FIFO sequencing queue | ~$0.40 |
| **Amazon S3** | 10 GB Raw (Glacier after 30d) + 20 GB Silver/Gold Iceberg | ~$1.20 |
| **Amazon DynamoDB** | On-Demand (~1M writes + 2M reads/month) | ~$2.50 |
| **Amazon Athena v3 Serverless** | 24 hourly `MERGE INTO` runs (~50 MB scan/run) + BI queries | ~$1.50 |
| **Amazon QuickSight** | 1 Author + Reader sessions | ~$29.00 |
| **KMS, CloudWatch, Secrets Manager** | 2 CMKs, 2 secrets, 14-day log retention, 12 alarms | ~$4.50 |
| **Total Estimated Production Cost** | **Full End-to-End Platform with BI Dashboard** | **~$40.30 / month** |

### Actual AWS Staging & Demo Spend
- **Total Available AWS Credits:** `$200.00`
- **Actual Estimated Consumption (Full Staging Deploy, 6.68K Webhooks, 3,901 Orders, QuickSight & Demo):** **`$1.24`** (`$198.76` remaining)
- **Net Billed Amount (AWS Cost Explorer across 19 services):** **`$0.00`**

### Cost Optimization Strategies
1. **Athena v3 Serverless over Scheduled Glue PySpark (ADR 005):** Reduces lakehouse compute from `$30–$60/month` to `~$1.50/month` (**> 90% compute savings**).
2. **Partition Pruning & Query Cutoff:** 14-day rolling `created_date` pruning keeps merge scans to KB–MBs, guarded by a `10 GB` per-query Workgroup cutoff.
3. **Zero NAT Gateway & Zero Kinesis Firehose:** Fully serverless design eliminates ~$32/month fixed hourly NAT Gateway charges.
4. **ARM64 Lambda & S3 Lifecycle:** Graviton2 Lambda lowers compute cost by ~20%; S3 Raw transitions to Glacier at day 30 and expires at day 365.
5. **AWS Budgets Alerts:** Configured at 80% threshold to protect the `$200` credit allocation.
