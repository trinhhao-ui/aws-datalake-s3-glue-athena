#!/usr/bin/env bash
# Test S3 Bucket Policy & KMS CMK trên AWS CloudShell
# Cách chạy: bash scripts/verify_week1_security.sh [stack-name] [region]

set -euo pipefail

STACK_NAME="${1:-datalake-foundation}"
REGION="${2:-us-east-1}"
PROBE_FILE="/tmp/test_upload.txt"
PROBE_KEY="raw/_test_upload.txt"

echo "--- Kiểm tra S3 & KMS (Stack: ${STACK_NAME}, Region: ${REGION}) ---"
aws sts get-caller-identity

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
printf "test-%s\n" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "${PROBE_FILE}"

echo ""
echo "[1/3] Thử upload không mã hóa (phải bị chặn AccessDenied)..."
if aws s3 cp "${PROBE_FILE}" "s3://${BUCKET_NAME}/${PROBE_KEY}" --region "${REGION}" 2>&1; then
  echo "FAIL: Upload không mã hóa lại thành công!"
  exit 1
else
  echo "PASS: Đã chặn upload không mã hóa."
fi

echo ""
echo "[2/3] Thử upload bằng khóa mặc định aws/s3 (phải bị chặn AccessDenied)..."
if aws s3 cp "${PROBE_FILE}" "s3://${BUCKET_NAME}/${PROBE_KEY}" --region "${REGION}" --sse aws:kms 2>&1; then
  echo "FAIL: Upload sai KMS key lại thành công!"
  exit 1
else
  echo "PASS: Đã chặn upload không dùng đúng CMK của nhóm."
fi

echo ""
echo "[3/3] Upload với đúng CMK ARN của nhóm (phải thành công)..."
aws s3 cp "${PROBE_FILE}" "s3://${BUCKET_NAME}/${PROBE_KEY}" \
  --region "${REGION}" \
  --sse aws:kms \
  --sse-kms-key-id "${KMS_KEY_ARN}"

echo ""
echo "Thông tin mã hóa của file vừa upload:"
aws s3api head-object \
  --region "${REGION}" \
  --bucket "${BUCKET_NAME}" \
  --key "${PROBE_KEY}" \
  --query "{SSE:ServerSideEncryption,KMSKey:SSEKMSKeyId,BucketKey:BucketKeyEnabled}" \
  --output table

aws s3 rm "s3://${BUCKET_NAME}/${PROBE_KEY}" --region "${REGION}"
rm -f "${PROBE_FILE}"
echo "--- Xong 3 bài test ---"
