#!/usr/bin/env bash
# Script dựng lại toàn bộ Data Lake từ Tuần 1 -> Tuần 3 (us-east-1, LabRole)
# Cách chạy:
#   bash scripts/rebuild_all.sh <bucket-name> [region]
# Ví dụ:
#   bash scripts/rebuild_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1
# Lưu ý:
#   - Chạy sau khi đã bật AWS Learner Lab và có đủ credentials trong session.
#   - Dùng tuần tự 3 stack CloudFormation: datalake-foundation -> datalake-glue -> datalake-automation.
#   - Bắt buộc dữ liệu CSV đã được chuẩn bị bằng scripts/prepare_nyc_taxi_data.py.

set -euo pipefail

BUCKET_NAME="${1:-datalake-nyc-taxi-24110013-us-east-1}"
REGION="${2:-us-east-1}"
PROJECT_TAG="DataLake-S3-Glue-Athena"
OWNER_TAG="24110013-24110040"

echo "=== [1/5] Deploy Week 1 stack: datalake-foundation ==="
aws cloudformation deploy \
  --region "${REGION}" \
  --stack-name datalake-foundation \
  --template-file infrastructure/week1-foundation.yaml \
  --parameter-overrides \
    ProjectName="${PROJECT_TAG}" \
    OwnerName="${OWNER_TAG}" \
    BucketName="${BUCKET_NAME}" \
  --tags Project="${PROJECT_TAG}" Owner="${OWNER_TAG}"

echo "=== [2/5] Upload Week 2 raw CSV (29 days) + zones (SSE-KMS CMK) ==="
bash scripts/upload_week2_raw.sh datalake-foundation "${REGION}" data_local/raw

echo "=== [3/5] Deploy Week 2 stack: datalake-glue & run initial crawler ==="
aws cloudformation deploy \
  --region "${REGION}" \
  --stack-name datalake-glue \
  --template-file infrastructure/week2-glue.yaml \
  --parameter-overrides \
    ProjectName="${PROJECT_TAG}" \
    OwnerName="${OWNER_TAG}" \
    BucketName="${BUCKET_NAME}" \
  --tags Project="${PROJECT_TAG}" Owner="${OWNER_TAG}"

aws glue start-crawler --region "${REGION}" --name nyc-taxi-raw-crawler || true

echo "=== [4/5] Deploy Week 3 stack: datalake-automation (Lambda + Alarm + Dashboard) ==="
aws cloudformation deploy \
  --region "${REGION}" \
  --stack-name datalake-automation \
  --template-file infrastructure/week3-automation.yaml \
  --parameter-overrides \
    ProjectName="${PROJECT_TAG}" \
    OwnerName="${OWNER_TAG}" \
    BucketName="${BUCKET_NAME}" \
  --tags Project="${PROJECT_TAG}" Owner="${OWNER_TAG}"

echo "=== [5/5] Attach S3 Event Notification (raw/trips/*.csv -> Lambda) ==="
LAMBDA_ARN=$(aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name datalake-automation \
  --query "Stacks[0].Outputs[?OutputKey=='LambdaFunctionArnOut'].OutputValue" \
  --output text)

aws s3api put-bucket-notification-configuration \
  --region "${REGION}" \
  --bucket "${BUCKET_NAME}" \
  --notification-configuration "{
    \"LambdaFunctionConfigurations\": [
      {
        \"Id\": \"TriggerCrawlerOnRawTripsCsv\",
        \"LambdaFunctionArn\": \"${LAMBDA_ARN}\",
        \"Events\": [\"s3:ObjectCreated:*\"],
        \"Filter\": {
          \"Key\": {
            \"FilterRules\": [
              {\"Name\": \"prefix\", \"Value\": \"raw/trips/\"},
              {\"Name\": \"suffix\", \"Value\": \".csv\"}
            ]
          }
        }
      }
    ]
  }"

echo "=== DONE: Hệ thống Tuần 1–3 đã sẵn sàng ==="
echo "Bước tiếp theo:"
echo "  1) Đợi Glue Crawler chạy xong lần đầu (29 ngày)."
echo "  2) Chạy sql/00_ctas_parquet.sql trên Athena (datalake-analytics-wg)."
echo "  3) Chạy: bash scripts/upload_week3_incremental.sh datalake-foundation ${REGION} data_local/incremental_staging/trips"
echo "  4) Chạy sql/02_week3_incremental_and_dq.sql và Glue Data Quality (sql/dqdl_trips_ruleset.dqdl)."
