#!/usr/bin/env bash
# Upload 29 ngÃ y CSV Ä‘áº§u (raw/trips/) vÃ  báº£ng zones (raw/zones/) lÃªn S3 kÃ¨m khÃ³a KMS CMK
# CÃ¡ch cháº¡y: bash scripts/upload_week2_raw.sh [stack-name] [region] [local-raw-dir]

set -euo pipefail

STACK_NAME="${1:-datalake-foundation}"
REGION="${2:-us-east-1}"
LOCAL_RAW_DIR="${3:-data_local/raw}"

TRIPS_DIR="${LOCAL_RAW_DIR}/trips"
ZONES_FILE="${LOCAL_RAW_DIR}/zones/taxi_zone_lookup.csv"

if [[ ! -d "${TRIPS_DIR}" ]]; then
  echo "Lá»—i: KhÃ´ng tÃ¬m tháº¥y thÆ° má»¥c ${TRIPS_DIR}. HÃ£y cháº¡y scripts/prepare_nyc_taxi_data.py trÆ°á»›c."
  exit 1
fi

if [[ ! -f "${ZONES_FILE}" ]]; then
  echo "Lá»—i: KhÃ´ng tÃ¬m tháº¥y file ${ZONES_FILE}."
  exit 1
fi

DAY_COUNT=$(find "${TRIPS_DIR}" -mindepth 1 -maxdepth 1 -type d -name "dt=*" | wc -l | tr -d ' ')
echo "--- Chuáº©n bá»‹ upload Tuáº§n 2 (${DAY_COUNT} thÆ° má»¥c ngÃ y + zones) ---"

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
echo "[1/3] Äá»“ng bá»™ ${TRIPS_DIR}/ -> s3://${BUCKET_NAME}/raw/trips/ (SSE-KMS CMK)..."
aws s3 sync "${TRIPS_DIR}/" "s3://${BUCKET_NAME}/raw/trips/" \
  --region "${REGION}" \
  --sse aws:kms \
  --sse-kms-key-id "${KMS_KEY_ARN}" \
  --exclude "*" \
  --include "dt=*/trips.csv"

echo ""
echo "[2/3] Upload ${ZONES_FILE} -> s3://${BUCKET_NAME}/raw/zones/taxi_zone_lookup.csv..."
aws s3 cp "${ZONES_FILE}" "s3://${BUCKET_NAME}/raw/zones/taxi_zone_lookup.csv" \
  --region "${REGION}" \
  --sse aws:kms \
  --sse-kms-key-id "${KMS_KEY_ARN}"

echo ""
echo "[3/3] Kiá»ƒm tra phÃ¢n vÃ¹ng vÃ  mÃ£ hÃ³a SSE-KMS trÃªn S3..."
aws s3 ls "s3://${BUCKET_NAME}/raw/trips/" --region "${REGION}" | head -n 10
echo "... (tá»•ng sá»‘ dÃ²ng thÆ° má»¥c dt= trÃªn S3):"
aws s3 ls "s3://${BUCKET_NAME}/raw/trips/" --region "${REGION}" | grep -c "PRE dt=" || true

aws s3api head-object \
  --region "${REGION}" \
  --bucket "${BUCKET_NAME}" \
  --key "raw/trips/dt=2025-01-01/trips.csv" \
  --query "{Key:'raw/trips/dt=2025-01-01/trips.csv',SSE:ServerSideEncryption,KMSKey:SSEKMSKeyId,BucketKey:BucketKeyEnabled}" \
  --output table

aws s3api head-object \
  --region "${REGION}" \
  --bucket "${BUCKET_NAME}" \
  --key "raw/zones/taxi_zone_lookup.csv" \
  --query "{Key:'raw/zones/taxi_zone_lookup.csv',SSE:ServerSideEncryption,KMSKey:SSEKMSKeyId,BucketKey:BucketKeyEnabled}" \
  --output table

echo "--- HoÃ n táº¥t upload dá»¯ liá»‡u Tuáº§n 2 ---"
