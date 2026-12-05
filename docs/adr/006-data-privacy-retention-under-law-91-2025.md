# ADR 006: Data Privacy, Masking and Retention under Law 91/2025/QH15

- **Status:** Accepted
- **Date:** 2026-11-10

## Context
Under Vietnamese Law on Personal Data Protection No. 91/2025/QH15 and Decree No. 356/2025/ND-CP (effective January 1, 2026), shipping order data contains Personally Identifiable Information (PII: recipient name, phone number, physical address).
Simultaneously, the Vietnam Accounting Law and Postal Law mandate retaining delivery contracts and accounting records for statutory audit periods (1 to 5 years).

## Decision
1. **Statutory Retention Basis:** Shipping orders are classified as statutory service contracts and accounting transaction records (Legal Obligation exemption). They are retained under strict security controls for the legal retention period. Raw is an operational backup; the curated Silver/Gold layers remain the analytical/statutory source of truth.
2. **Column-Level Masking View:** Expose an Athena SQL View for BI and data analysts where PII fields are masked:
   `CONCAT(SUBSTR(to_phone, 1, 3), '*****', SUBSTR(to_phone, 9, 2))`.
3. **Row-Level Redaction:** When a legitimate data-subject deletion request is approved, set `to_name`, `to_phone`, and `to_address` to `'REDACTED'` in Iceberg `orders` and DynamoDB, and set `is_redacted=true`. Later processor writes and Iceberg MERGE operations must preserve the marker.
4. **Lifecycle Expiry:** Raw data in S3 is retained as statutory evidence: 30 days hot in S3 Standard, then transitioned to Glacier, with hard expiry after 365 days. Objects in Glacier must be restored before replay or backfill.

## Consequences
- **Positive:**
  - Full compliance with Law 91/2025/QH15 without violating legal accounting retention mandates.
  - Avoids overly complex per-customer crypto-shredding key management.
- **Negative:**
  - Analysts cannot access raw phone numbers without formal compliance approval.

