# IAM Role Matrix — Data Security & Compliance

This document defines the minimum access boundary for the current GHN
architecture. It is an access contract for CDK/IAM implementation and review;
it does not grant permissions by itself.

## Data classification

`to_name`, `to_phone`, and `to_address` are PII. The Iceberg table
`ghn_analytics.orders` and DynamoDB `OrdersTable` are protected operational
surfaces. `ghn_analytics.orders_masked` and `delivery_kpis` are the approved BI
surfaces. Raw and Bronze contain source payloads and must not be exposed to
Analyst roles.

## Matrix

| Principal / role | S3 Raw | S3 Curated / Bronze | DynamoDB Orders | Watchlist / Recon State | SQS | Athena / Glue | Approved purpose |
|---|---|---|---|---|---|---|---|
| Webhook Receiver Lambda | put only | none | Watchlist read/write | Watchlist read/write | send to Webhook FIFO | none | Authenticate callbacks, archive source, enqueue events |
| Reconciler Lambda | put only | none | read Orders | read/write | send to Webhook FIFO | none | Reconcile open orders with GHN |
| Processor Lambda | read raw replay; no delete | read/write required Bronze path | read/write Orders | none | consume Webhook FIFO; send Processing DLQ | none | Transform, state-check, persist and archive |
| Athena Curation / Step Functions | read | read/write Iceberg data | none | none | none | query/merge approved catalog | Silver/Gold curation and maintenance |
| BI Analyst | deny | deny raw/bronze | deny | deny | deny | `SELECT` only on `orders_masked`, `delivery_kpis` | KPI and operational analysis without raw PII |
| CSKH / Operations | deny raw | deny raw/bronze | approved point lookup only | deny | deny | no direct raw-table access | Customer support order lookup |
| Security / Compliance | approved audit only | approved audit only | approved audit/redaction | approved audit | approved audit | inspect views, policies and audit evidence | Privacy review and approved redaction |
| Administrator / Deploy role | deploy-time only | deploy-time only | deploy-time only | deploy-time only | deploy-time only | manage infrastructure/policies | CDK deployment and emergency administration |

The actual policy should use resource ARNs and least privilege. A role should
not receive `s3:*`, `dynamodb:*`, or `athena:*` merely because it needs one
read or write operation.

## Non-negotiable controls

The Analyst role must not have `SELECT` on `ghn_analytics.orders`, `SELECT`
on raw/Bronze locations, or permission to read DynamoDB PII. It may read only
`ghn_analytics.orders_masked` and `ghn_analytics.delivery_kpis`.

The masked view must omit `to_address`, mask `to_name` and `to_phone`, and
preserve the literal `REDACTED`. Gold KPI tables must not contain PII columns.

Redaction is an approved Security/Compliance operation. It must be auditable,
run in dry-run mode first, update both serving and Iceberg records, and set
`is_redacted=true` so later webhook, reconciliation, or MERGE processing cannot
restore the PII.

S3 Raw and Curated use domain-specific customer-managed KMS keys with rotation.
DynamoDB and SQS use AWS-managed KMS encryption under the accepted 2B trade-off;
this still provides at-rest encryption but does not provide per-domain CMK
revocation.

## Verification checklist

The following negative checks are required before an Analyst role is approved:

```text
SELECT * FROM ghn_analytics.orders;          -- must be AccessDenied
SELECT * FROM orders_masked;                 -- allowed
SELECT * FROM ghn_analytics.delivery_kpis;  -- allowed
S3 GetObject on raw/                       -- must be denied
DynamoDB GetItem on OrdersTable            -- must be denied
```

The exact AWS policy test is environment-specific. Local verification covers
schema, SQL references, masking output, and fixture/log scans; AWS verification
must be recorded separately after deployment.
