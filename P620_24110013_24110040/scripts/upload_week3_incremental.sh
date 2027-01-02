#!/usr/bin/env bash
# Upload 2 ngày holdout (dt=2025-01-30, dt=2025-01-31) lên S3 raw/trips/ với SSE-KMS CMK
# để kích hoạt luồng tự động: S3 Event -> Lambda -> Glue Crawler.
# Cách chạy: bash scripts/upload_week3_incremental.sh [foundation-stack] [region] [staging-dir]

set -euo pipefail

STACK_NAME="${1:-datalake-foundation}"
REGION="${2:-us-east-1}"
STAGING_DIR="${3:-data_local/incremental_staging}"

if [[ ! -d "${STAGING_DIR}" ]]; then
  echo "Lỗi: Không tìm thấy thư mục ${STAGING_DIR}."
  exit 1
fi

DAY_COUNT=$(find "${STAGING_DIR}" -mindepth 1 -maxdepth 1 -type d -name "dt=*" | wc -l | tr -d ' ')
echo "--- Chuẩn bị upload incremental Tuần 3 (${DAY_COUNT} thư mục ngày holdout) ---"

BUCKET_NAME=$(aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketNameOut'].OutputValue" \
  --output text)

KMS_KEY_ARN=$(aws cloudformation describe-stacks \
  --region "${REGION}" \
  --stack-name "${STACK_NAME}" \
  --query "Stacks[0].Outputs[?OutputKey=='KmsKeyArnOut'].OutputValue" \
  --output text)

echo "Bucket : ${BUCKET_NAME}"
echo "CMK ARN: ${KMS_KEY_ARN}"

echo ""
echo "[1/2] Upload ${STAGING_DIR}/ -> s3://${BUCKET_NAME}/raw/trips/ (SSE-KMS CMK)..."
aws s3 sync "${STAGING_DIR}/" "s3://${BUCKET_NAME}/raw/trips/" \
  --region "${REGION}" \
  --sse aws:kms \
  --sse-kms-key-id "${KMS_KEY_ARN}" \
  --exclude "*" \
  --include "dt=*/trips.csv"

echo ""
echo "[2/2] Kiểm tra phân vùng mới và mã hóa SSE-KMS trên S3..."
for DAY in "2025-01-30" "2025-01-31"; do
  KEY="raw/trips/dt=${DAY}/trips.csv"
  aws s3api head-object \
    --region "${REGION}" \
    --bucket "${BUCKET_NAME}" \
    --key "${KEY}" \
    --query "{Key:'${KEY}',SSE:ServerSideEncryption,KMSKey:SSEKMSKeyId,BucketKey:BucketKeyEnabled}" \
    --output table
done

echo "--- Hoàn tất upload 2 ngày holdout. Kiểm tra CloudWatch Logs & Glue Crawler ---"
