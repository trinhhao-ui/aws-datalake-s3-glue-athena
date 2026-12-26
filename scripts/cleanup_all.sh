#!/usr/bin/env bash
# Script dọn dẹp sạch toàn bộ tài nguyên Data Lake (Tuần 4 — CHỈ CHẠY SAU KHI ĐÃ QUAY XONG VIDEO DEMO & CHỤP COST EXPLORER)
# Cách chạy:
#   bash scripts/cleanup_all.sh <bucket-name> [region]
# Ví dụ:
#   bash scripts/cleanup_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1

set -euo pipefail

BUCKET_NAME="${1:-datalake-nyc-taxi-24110013-us-east-1}"
REGION="${2:-us-east-1}"

echo "========================================================================"
echo "CANH BAO: Lenh nay se XOA TOAN BO 3 STACK & DU LIEU TRONG S3 BUCKET:"
echo "  - Region      : ${REGION}"
echo "  - Bucket      : s3://${BUCKET_NAME}"
echo "  - Stacks      : datalake-automation -> datalake-glue -> datalake-foundation"
echo "  - Luu y       : CHI chay sau khi da quay xong Demo Video va chup Cost Explorer!"
echo "========================================================================"
read -r -p "Go chinh xac 'DELETE' de xac nhan xoa: " CONFIRM
if [[ "${CONFIRM}" != "DELETE" ]]; then
  echo "Da huy thao tac cleanup."
  exit 1
fi

echo "=== [1/4] Xoa stack datalake-automation (Lambda, Alarm, Dashboard) ==="
aws cloudformation delete-stack --region "${REGION}" --stack-name datalake-automation
aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name datalake-automation

echo "=== [2/4] Xoa stack datalake-glue (Glue Crawler & Glue Database) ==="
aws cloudformation delete-stack --region "${REGION}" --stack-name datalake-glue
aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name datalake-glue

echo "=== [3/4] Xoa toan bo object trong S3 bucket s3://${BUCKET_NAME} ==="
aws s3 rm "s3://${BUCKET_NAME}" --recursive --region "${REGION}"

echo "=== [4/4] Xoa stack datalake-foundation (S3 Bucket, KMS CMK -> PendingDeletion, Athena WG) ==="
aws cloudformation delete-stack --region "${REGION}" --stack-name datalake-foundation
aws cloudformation wait stack-delete-complete --region "${REGION}" --stack-name datalake-foundation

echo "=== KIEM CHUNG SAU CLEANUP (chup man hinh luu vao evidence/week4/) ==="
echo "--- Active CloudFormation stacks ---"
aws cloudformation list-stacks \
  --region "${REGION}" \
  --stack-status-filter CREATE_COMPLETE UPDATE_COMPLETE ROLLBACK_COMPLETE DELETE_FAILED \
  --query "StackSummaries[].{Name:StackName,Status:StackStatus}" \
  --output table

echo "--- S3 Buckets ---"
aws s3 ls

echo "--- KMS Key status (ky vong PendingDeletion) ---"
aws kms list-aliases --region "${REGION}" --query "Aliases[?AliasName=='alias/datalake-s3-kms']" --output table

echo "=== DONE: Da don sach tai nguyen. Hay chup anh xac nhan va bam End Lab! ==="
