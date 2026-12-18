# Hướng dẫn Dọn dẹp Tài nguyên (Resource Clean-up Guide)

Tài liệu này hướng dẫn quy trình dọn dẹp triệt để toàn bộ tài nguyên trên **AWS** (sau khi hoàn tất demo/workshop) và trên **môi trường Local Docker**, nhằm tránh phát sinh chi phí ngoài ý muốn trên tài khoản AWS.

> [!CAUTION]
> Trong kiến trúc CDK của dự án, các tài nguyên lưu trữ dữ liệu cốt lõi (S3 Buckets, DynamoDB Tables, KMS CMKs, SQS DLQs và Secrets Manager) được cấu hình `RemovalPolicy.RETAIN` để bảo vệ dữ liệu production. Do đó, chạy `cdk destroy --all` **chỉ xóa tài nguyên tính toán**, bạn bắt buộc phải thực hiện thêm **Bước 2** để dọn sạch các tài nguyên giữ lại.

---

## Phần A — Dọn dẹp tài nguyên trên AWS

### Bước 1: Tắt lịch tự động & Hủy toàn bộ 5 AWS CDK Stacks

Đặt biến môi trường giống lúc deploy:

```bash
export AWS_DEFAULT_REGION="ap-southeast-1"
export PROJECT="ghn-analytics"
export ENV_NAME="dev"
```

Hủy toàn bộ 5 stack (`monitoring`, `analytics`, `processing`, `ingestion`, `base`) theo đúng thứ tự phụ thuộc ngược:

```bash
cd cdk
cdk destroy --all --force -c alert_email="<your-email>"
cd ..
```

*(Nếu dùng PowerShell trên Windows, thay `cdk` bằng `cdk.cmd`.)*

**Minh chứng AWS CloudFormation Console (xác nhận toàn bộ stacks đã xóa sạch):**

![AWS CloudFormation Clean-up](submission/aws-console-cleanup-cfn.png)

---

### Bước 2: Xóa các tài nguyên có `RemovalPolicy.RETAIN`

#### 2.1. Làm rỗng và xóa các S3 Buckets (`raw`, `curated`, `athena-results`)
Kiểm tra danh sách bucket thuộc dự án:

```bash
aws s3 ls | grep "${PROJECT}-${ENV_NAME}"
```

Với mỗi bucket (ví dụ `ghn-analytics-dev-raw-...`, `ghn-analytics-dev-curated-...`), xóa toàn bộ object (bao gồm cả các phiên bản cũ nếu bật Versioning) rồi xóa bucket:

```bash
# Thay <BUCKET_NAME> bằng tên bucket thực tế từ lệnh trên
aws s3 rm s3://<BUCKET_NAME> --recursive

# Nếu bucket có bật Versioning, xóa toàn bộ Object Versions & Delete Markers:
aws s3api delete-objects \
  --bucket <BUCKET_NAME> \
  --delete "$(aws s3api list-object-versions --bucket <BUCKET_NAME> \
  --query '{Objects: Versions[].{Key:Key,VersionId:VersionId}}' --output json)" 2>/dev/null || true

aws s3api delete-objects \
  --bucket <BUCKET_NAME> \
  --delete "$(aws s3api list-object-versions --bucket <BUCKET_NAME> \
  --query '{Objects: DeleteMarkers[].{Key:Key,VersionId:VersionId}}' --output json)" 2>/dev/null || true

aws s3 rb s3://<BUCKET_NAME> --force
```

#### 2.2. Xóa các bảng DynamoDB (`orders`, `watchlist`, `recon-state`)

```bash
aws dynamodb list-tables --query "TableNames[?contains(@, '${PROJECT}-${ENV_NAME}')]" --output text
```

Xóa từng bảng trả về:

```bash
aws dynamodb delete-table --table-name <TABLE_NAME>
```

#### 2.3. Xóa các SQS Dead-Letter Queues (`ingest-dlq`, `webhook-dlq`, `processing-dlq`)

```bash
aws sqs list-queues --queue-name-prefix "${PROJECT}-${ENV_NAME}" --output text
```

Xóa từng queue URL trả về:

```bash
aws sqs delete-queue --queue-url <QUEUE_URL>
```

#### 2.4. Xóa Secrets trong AWS Secrets Manager

```bash
aws secretsmanager list-secrets \
  --query "SecretList[?contains(Name, '${PROJECT}-${ENV_NAME}')].Name" --output text
```

Xóa ngay không chờ thời gian phục hồi (để tránh tính phí `$0.40/secret/tháng`):

```bash
aws secretsmanager delete-secret --secret-id <SECRET_NAME> --force-delete-without-recovery
```

#### 2.5. Lên lịch xóa khóa AWS KMS CMK (`raw_data_key`, `curated_data_key`)
> [!NOTE]
> KMS CMK có phí `$1.00/key/tháng` và AWS yêu cầu thời gian chờ tối thiểu **7 ngày** trước khi xóa vĩnh viễn.

```bash
aws kms list-aliases --query "Aliases[?contains(AliasName, '${PROJECT}')].[AliasName,TargetKeyId]" --output table

# Đặt lịch xóa sau 7 ngày (thay <KEY_ID> bằng TargetKeyId)
aws kms schedule-key-deletion --key-id <KEY_ID> --pending-window-in-days 7
```

#### 2.6. Xóa AWS Glue Database & CloudWatch Log Groups còn sót

```bash
# Xóa Glue Database (nếu tạo thủ công hoặc còn sót)
aws glue delete-database --name ghn_analytics 2>/dev/null || true

# Liệt kê và xóa CloudWatch Log Groups của dự án
for lg in $(aws logs describe-log-groups \
  --log-group-name-prefix "/aws/lambda/${PROJECT}-${ENV_NAME}" \
  --query "logGroups[].logGroupName" --output text); do
  aws logs delete-log-group --log-group-name "$lg"
done
```

---

### Bước 3: Hủy Amazon QuickSight (Nếu đã kích hoạt cho Demo)

Amazon QuickSight tính phí theo tháng (`~$24/Author/tháng`) và không nằm trong CDK stack:
1. Mở **Amazon QuickSight Console** → biểu tượng tài khoản góc trên bên phải → **Manage QuickSight**.
2. Chọn **Account settings** → **Manage** → tắt *Account termination protection* (nếu bật) và chọn **Delete account** (hoặc hủy gói Author nếu không còn nhu cầu sử dụng).

---

### Bước 4: Kiểm tra lại bằng AWS Billing & Cost Explorer

Sau 24 giờ, mở **AWS Billing & Cost Management → Cost Explorer** để xác nhận không còn chi phí phát sinh từ Lambda, DynamoDB, S3, KMS, Secrets Manager hoặc QuickSight.

**Minh chứng AWS Billing sau khi dọn dẹp tài nguyên:**

![AWS Billing Clean-up](submission/aws-console-cleanup-billing.png)

---

## Phần B — Dọn dẹp môi trường Local Docker

Để giải phóng RAM, cổng mạng và ổ cứng trên máy cá nhân:

```bash
# Dừng toàn bộ container (Trino, MinIO, LocalStack, Iceberg REST) và xóa volumes
docker compose down -v

# (Tùy chọn) Xóa thư mục build tạm và cache test
rm -rf build/ cdk.out/ cdk/cdk.out/ .pytest_cache/ coverage.xml
```
