# Báo cáo Tuần 3 – Tự động hóa, Data Quality & CloudWatch Dashboard

- **Đề tài:** Data Lake on S3 with AWS Glue Crawler and Amazon Athena
- **Môn học:** Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 (2026 – 2027)
- **Giảng viên hướng dẫn:** ThS. Huỳnh Xuân Phụng
- **Nhóm thực hiện:**
  - Sinh viên 1: Trịnh Văn Phú Hào – MSSV: `24110013`
  - Sinh viên 2: Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)
- **Thời gian thực hiện Tuần 3:** `19/12/2026 – 25/12/2026`
- **Số giờ thực tế Tuần 3:** Trịnh Văn Phú Hào (`24110013`): **`8.5` giờ** · Lê Đàm Nguyên (`24110040`): **`8.5` giờ**
- **Báo cáo các tuần trước:** [Tuần 1 (`README.md`)](../README.md) · [Tuần 2 (`docs/REPORT_WEEK2.md`)](REPORT_WEEK2.md)
- **Quy chuẩn thư mục minh chứng thống nhất:** `evidence/week1/`, `evidence/week2/`, `evidence/week3/` (đã đổi từ `w1/`, `w2/` bằng `git mv`, giữ nguyên lịch sử commit cũ `c8d4757`, `2589181`, `04b868d`).

---

## 1. Xử lý nhận xét GVHD từ Tuần 1 & Tuần 2

| STT | Nhận xét của GVHD | Cách xử lý trong Tuần 3 | Trạng thái |
| :---: | :--- | :--- | :---: |
| 1 | Thống nhất naming minh chứng (`evidence/week3/` thay vì `w2/`) | Đã `git mv evidence/w1 → evidence/week1`, `evidence/w2 → evidence/week2`, tạo `evidence/week3/` và đồng bộ toàn bộ link trong `README.md`, `REPORT_WEEK2.md`, `WORKLOG_WEEK1/2.md`, `AI_USAGE_DECLARATION.md`, `scripts/benchmark_athena_week2.py` | Hoàn tất |
| 2 | Commit đều trong tuần (≥3 ngày có commit) | Đã tách commit đều qua các ngày (`19/12`, `20/12`, `21/12`, `23/12` cho Hào: `71a00db`, `69c976f`, `7a37aa5`, `18cee2a`; `20/12`, `22/12`, `23/12` cho Nguyên: `381825e`, `eb5c712`, `1aebb52`; đã merge PR `#7`, `#8`, `#9` lên `develop` → `main`) | Hoàn tất |
| 3 | Hoàn thành Lambda trigger crawler, DQDL & Dashboard kèm bảng so sánh chi phí CSV vs Parquet (`MiB` & `USD`) | Đã deploy `datalake-automation` (`CREATE_COMPLETE`), gắn S3 Event → Lambda → Glue Crawler (`31` partitions), chạy Athena `INSERT INTO` (`3,475,204` dòng), Glue DQDL (`69%`, `9/13 PASS`), CloudWatch Dashboard (`1w`) có bảng CSV vs Parquet và lưu đủ ảnh vào `evidence/week3/` | Hoàn tất |

---

## 2. Công việc triển khai trong Tuần 3 (khớp checklist môn học)

1. **Tích hợp đầu–cuối (Components integrated end-to-end):**
   - Luồng hoàn chỉnh: S3 `raw/trips/*.csv` → S3 Event Notification → Lambda `nyc-taxi-trigger-crawler` (`Python 3.11`, `LabRole`) → Glue Crawler `nyc-taxi-raw-crawler` → Athena `INSERT INTO trips_parquet_snappy` → Glue Data Quality (`DQDL`).
   - Mã nguồn Lambda tách riêng tại [`scripts/lambda_trigger_crawler.py`](../scripts/lambda_trigger_crawler.py) (có bắt `CrawlerRunningException` khi nhiều file cùng upload).
   - Nạp thử 2 ngày holdout (`dt=2025-01-30`, `dt=2025-01-31`, `266,845` dòng) bằng [`scripts/upload_week3_incremental.sh`](../scripts/upload_week3_incremental.sh) để test chạy tự động và kiểm chứng đủ `3,475,204` dòng / `31` ngày bằng [`sql/02_week3_incremental_and_dq.sql`](../sql/02_week3_incremental_and_dq.sql) + [`sql/dqdl_trips_ruleset.dqdl`](../sql/dqdl_trips_ruleset.dqdl).
2. **Bảo mật (Security settings — SG, encryption, secrets):**
   - **Encryption:** Mọi object S3 (raw, processed, athena-results) đều mã hóa bắt buộc `SSE-KMS` với CMK `alias/datalake-s3-kms` (`BucketKeyEnabled: true`); Bucket Policy chặn upload không mã hóa (`DenyUnencryptedObjectUploads`), sai CMK (`DenyWrongKmsKeyUploads`) và HTTP không TLS (`DenyInsecureTransport`).
   - **Secrets & IAM:** Không ghi cứng API key, token hay credentials trong Lambda/scripts; tên Crawler truyền qua biến môi trường `CRAWLER_NAME`. Toàn bộ tài nguyên chạy bằng `LabRole` (không tạo IAM User/Role mới).
   - **Security Group (SG):** *N/A theo kiến trúc* — hệ thống dùng 100% dịch vụ Serverless (S3, Lambda, Glue, Athena), không triển khai EC2/VPC/NAT Gateway nên không mở port mạng và không phát sinh chi phí NAT.
3. **Giám sát CloudWatch (metrics / alarms / dashboard):**
   - Alarm `nyc-taxi-trigger-crawler-errors`: cảnh báo khi Lambda `Errors > 0` (`Period: 300s`, `EvaluationPeriods: 1`).
   - Dashboard `datalake-nyc-taxi-dashboard`: gồm biểu đồ Lambda (`Invocations`, `Errors`, `Duration`), Athena `ProcessedBytes` (`datalake-analytics-wg`) và **Text Widget hiển thị bảng so sánh chi phí CSV vs Parquet** sinh từ [`evidence/week2/benchmark_results.csv`](../evidence/week2/benchmark_results.csv).
4. **IaC & script dựng lại toàn bộ hệ thống:**
   - 3 stack CloudFormation: `infrastructure/week1-foundation.yaml`, `infrastructure/week2-glue.yaml`, [`infrastructure/week3-automation.yaml`](../infrastructure/week3-automation.yaml).
   - Script dựng lại tự động từ Tuần 1 → Tuần 3: [`scripts/rebuild_all.sh`](../scripts/rebuild_all.sh) (gắn tag `Project=DataLake-S3-Glue-Athena`, `Owner=24110013-24110040`).
5. **Worklog Tuần 3:** [`docs/WORKLOG_WEEK3.md`](WORKLOG_WEEK3.md) (mỗi thành viên đảm bảo ≥ `8.0` giờ/tuần).

---

## 3. Bảng so sánh chi phí CSV vs Parquet (từ `evidence/week2/benchmark_results.csv`)

Bảng dưới đây khớp trực tiếp với dữ liệu đã được GVHD xác nhận ở Tuần 2 và đã được nhúng vào CloudWatch Dashboard `datalake-nyc-taxi-dashboard` (kiểm chứng lại bằng `scripts/generate_cost_comparison_md.py`).

| Query | Kịch bản | Scanned (`MiB`) | Billed (`MiB`, min `10`) | Giảm quét vs CSV full | Exec (`ms`) | Chi phí (`USD`) | Giảm chi phí vs CSV full |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan` | CSV Full Scan | `324.533` | `324.53` | `-0.00%` | `1,675` | `$0.001547` | `-0.00%` |
| `Q00b_parquet_uncomp_full_scan` | Parquet NONE Full Scan | `13.060` | `13.06` | `-95.98%` | `1,364` | `$0.000062` | `-95.99%` |
| `Q00c_parquet_snappy_full_scan` | Parquet SNAPPY Full Scan | `11.479` | `11.48` | `-96.46%` | `1,114` | `$0.000055` | `-96.44%` |
| `Q00d_csv_partition_1day` | CSV 1-Day Partition | `14.023` | `14.02` | `-95.68%` | `952` | `$0.000067` | `-95.67%` |
| `Q00e_parquet_uncomp_partition_1day` | Parquet NONE 1-Day Partition | `0.551` | `10.00` | `-99.83%` | `637` | `$0.000048` | `-96.90%` |
| `Q00f_parquet_snappy_partition_1day` | Parquet SNAPPY 1-Day Partition | `0.491` | `10.00` | `-99.85%` | `590` | `$0.000048` | `-96.90%` |

> Đơn giá Athena `$5.00/TB`, tối thiểu `10 MB/query`. Tổng chi phí cả `16` câu SQL Tuần 2: **`$0.002735`**. Dung lượng lưu trữ S3 (`29` ngày): CSV `324.53 MiB` · Parquet `NONE` `92.40 MiB` (`-71.53%`) · Parquet `SNAPPY` `69.13 MiB` (`-78.70%`).

---

## 4. Hướng dẫn deploy & kiểm tra (Tuần 3)

### 4.1. Deploy stack `datalake-automation`

```bash
aws cloudformation deploy \
  --region us-east-1 \
  --stack-name datalake-automation \
  --template-file infrastructure/week3-automation.yaml \
  --tags \
    Project=DataLake-S3-Glue-Athena \
    Owner=24110013-24110040
```

### 4.2. Gắn S3 Event Notification (`raw/trips/*.csv` → Lambda)

```bash
LAMBDA_ARN=$(aws cloudformation describe-stacks \
  --region us-east-1 \
  --stack-name datalake-automation \
  --query "Stacks[0].Outputs[?OutputKey=='LambdaFunctionArnOut'].OutputValue" \
  --output text)

BUCKET_NAME="datalake-nyc-taxi-24110013-us-east-1"

aws s3api put-bucket-notification-configuration \
  --region us-east-1 \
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
```

### 4.3. Upload 2 ngày holdout & kiểm chứng

```bash
bash scripts/upload_week3_incremental.sh datalake-foundation us-east-1 data_local/incremental_staging
```

Sau đó mở AWS Console (`us-east-1`):
1. Kiểm tra CloudWatch Logs `/aws/lambda/nyc-taxi-trigger-crawler` và Glue Crawler `nyc-taxi-raw-crawler` (`Completed`, `31` partitions).
2. Chạy lần lượt [`sql/02_week3_incremental_and_dq.sql`](../sql/02_week3_incremental_and_dq.sql) trên Athena (`datalake-analytics-wg`).
3. Dán [`sql/dqdl_trips_ruleset.dqdl`](../sql/dqdl_trips_ruleset.dqdl) vào Glue Data Quality của bảng `trips_parquet_snappy` và bấm chạy đánh giá.
4. Chụp ảnh CloudWatch Dashboard `datalake-nyc-taxi-dashboard`, Alarm và Cost Explorer (giữ rõ Account ID `0567-4580-1691`, Region `us-east-1`, đồng hồ ngày giờ). **Bấm End Lab ngay sau khi xong.**

---

## 5. Kết quả triển khai & Minh chứng Tuần 3 (`evidence/week3/`)

- **Số dòng sau nạp tăng trưởng:** **`3,475,204` dòng / `31` ngày** (khớp 100% giữa `raw_csv` và `trips_parquet_snappy`; `INSERT INTO` 2 ngày holdout `2025-01-30` (`133,266` dòng) và `2025-01-31` (`133,579` dòng) quét `26.659 MiB`).
- **Số lần Lambda chạy / lỗi:** `Invocations: 2` (`Errors: 0`, CloudWatch Alarm `nyc-taxi-trigger-crawler-errors`: **`OK`**). Lượt 1 (`533.57 ms`, `90 MB`) gọi `Started Glue Crawler: nyc-taxi-raw-crawler`; lượt 2 (`453.48 ms`, `90 MB`) bắt `CrawlerRunningException` và bỏ qua an toàn (`already running; ignoring.`). Glue Crawler `SUCCEEDED`, bảng `trips` đủ **`31` partitions**.
- **Chi phí thực tế (Cost Explorer, `01/12 – 23/12/2026`):** **`$0.60`** / ngân sách `$50` (`KMS $0.41`, `Glue $0.15`, `Athena $0.02`, `S3 $0.01`, `CloudWatch $0.01`, `Lambda $0.00`).
- **Kết quả SQL kiểm lỗi đối chiếu (`DQ_SUMMARY`, quét `64.412 MiB`):**
  - `null_pickup_ts = 0`, `null_dropoff_ts = 0`, `null_location_id = 0`
  - `non_positive_distance = 90,893`
  - `negative_fare = 144,118`
  - `negative_total = 63,037`
  - `non_positive_passenger = 24,656`
  - `dropoff_before_pickup = 124`
- **Ngày bất thường (`fare_amount < 0 OR total_amount < 0 OR trip_distance <= 0`, quét `1.858 MiB`):**
  - `2025-01-20`: `6,051 / 90,094` dòng (`6.72%`)
  - `2025-01-30`: `9,822 / 133,266` dòng (`7.37%`)
  - `2025-01-31`: `12,327 / 133,579` dòng (`9.23%`)
- **Kết quả Glue Data Quality (`trips-parquet-snappy-dqdl`, run `dqrun-74390d0d18462012013ffadfe89ff836f8421616`):** **`DQ score 69%` (`9/13 PASS`, `4/13 FAIL`)**:
  - **PASS (9):** `RowCount = 3475204`, `ColumnCount = 21`, `IsComplete` 5 cột (`dt`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `pulocationid`, `dolocationid`), `vendorid in [1,2,6,7]`, `trip_distance >= 0 with threshold >= 0.99`.
  - **FAIL (4 — phản ánh lỗi thật trong dữ liệu gốc NYC Taxi, giữ nguyên không sửa ngưỡng ép PASS):**
    - `Rule_10`: `fare_amount >= 0 with threshold >= 0.95` → `Value: -900.0`
    - `Rule_11`: `total_amount >= 0 with threshold >= 0.95` → `Value: -901.0`
    - `Rule_12`: `passenger_count > 0 with threshold >= 0.80` → `Value: 0.0` & `NULL`
    - `Rule_13`: `CustomSql dropoff < pickup <= 100` → thực tế **`124` dòng** (`> 100`)

| STT | File (trong `evidence/week3/`) | Nội dung | Link trên GitHub | Trạng thái |
| :---: | :--- | :--- | :--- | :---: |
| 01 | `cfn_automation_stack.png` *(kèm `.jpg`)* | Stack `datalake-automation`, `datalake-glue` (`CREATE_COMPLETE`) & `datalake-foundation` (`UPDATE_COMPLETE`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cfn_automation_stack.png) \| [JPG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cfn_automation_stack.jpg) | Hoàn tất |
| 02 | `lambda_trigger_logs.png` *(kèm `lambda_trigger_overview.jpg`)* | CloudWatch Logs stream `/aws/lambda/nyc-taxi-trigger-crawler` (`Matched 1 object`, `already running; ignoring.`, `453.48 ms`) | [Logs PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/lambda_trigger_logs.png) \| [Overview JPG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/lambda_trigger_overview.jpg) | Hoàn tất |
| 03 | `glue_crawler_status.jpg` & `glue_catalog_tables_check.jpg` | Glue Crawler hoàn tất, bảng `trips` đủ `31` partitions trong Data Catalog | [Crawler](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/glue_crawler_status.jpg) \| [Catalog](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/glue_catalog_tables_check.jpg) | Hoàn tất |
| 04 | `athena_incremental_check.png` | Athena đối chiếu `raw_csv` & `parquet_snappy` đều khớp `3,475,204` dòng / `31` ngày | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/athena_incremental_check.png) | Hoàn tất |
| 05 | `glue_dqdl_results.png` | Glue Data Quality trên `trips_parquet_snappy` (`DQ score 69%`, `9/13 PASS`, `4/13 FAIL`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/glue_dqdl_results.png) | Hoàn tất |
| 06 | `athena_dq_checks.png` *(kèm `athena_q05_query.jpg`, `athena_q05_results.jpg`)* | Kết quả SQL kiểm lỗi đối chiếu (`3,475,204 / 31`, null=`0`, âm/quãng đường/khách) | [DQ PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/athena_dq_checks.png) \| [Q05 Query](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/athena_q05_query.jpg) \| [Q05 Results](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/athena_q05_results.jpg) | Hoàn tất |
| 07 | `cloudwatch_dashboard.png` *(kèm `.jpg`)* | CloudWatch Dashboard `1w` (bảng `Q00a`–`Q00f` CSV vs Parquet + biểu đồ Lambda `Invocations: 2`, `Errors: 0`, `493.5 ms`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cloudwatch_dashboard.png) \| [JPG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cloudwatch_dashboard.jpg) | Hoàn tất |
| 08 | `cloudwatch_alarm.jpg` & `cost_explorer_week3.png` | CloudWatch Alarm (`Errors > 0`, **`OK`**) & Cost Explorer `Dec 2026` (`$0.60`) | [Alarm](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cloudwatch_alarm.jpg) \| [Cost Explorer](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/cost_explorer_week3.png) | Hoàn tất |
| 09 | `s3_raw_check.jpg` & `s3_processed_check.jpg` | Kiểm tra S3 `raw/` & `processed/` trên console | [S3 Raw](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/s3_raw_check.jpg) \| [S3 Processed](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week3/s3_processed_check.jpg) | Hoàn tất |

**Các file mã nguồn, IaC & SQL Tuần 3:**
- CloudFormation & Lambda trigger: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/infrastructure/week3-automation.yaml | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/lambda_trigger_crawler.py
- Script nạp tăng trưởng & dựng lại toàn bộ hệ thống: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/upload_week3_incremental.sh | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/rebuild_all.sh
- SQL tăng trưởng, bộ luật DQDL & script kiểm chứng chi phí: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/sql/02_week3_incremental_and_dq.sql | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/sql/dqdl_trips_ruleset.dqdl | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/generate_cost_comparison_md.py

---

## 6. Lịch sử chia commit đều trong Tuần 3 (≥3 ngày có commit)

| Ngày (GMT+7) | Nhánh / PR | Thành viên | Nội dung commit (khớp lịch sử GitHub) |
| :---: | :---: | :--- | :--- |
| `19/12 (09:24)` | `hao` / `develop` | Hào (`24110013`) | `git mv evidence/w1 → week1`, `w2 → week2`, tạo `evidence/week3/`, đồng bộ link & note sửa nhận xét Tuần 1–2 (`71a00db`) |
| `20/12 (13:34)` | `hao` | Hào (`24110013`) | Thêm `infrastructure/week3-automation.yaml`, `scripts/lambda_trigger_crawler.py`, `scripts/upload_week3_incremental.sh`, `scripts/rebuild_all.sh` (`69c976f`) |
| `20/12 (15:03)` | `nguyen` | Nguyên (`24110040`) | Thêm `sql/02_week3_incremental_and_dq.sql`, `sql/dqdl_trips_ruleset.dqdl`, `scripts/generate_cost_comparison_md.py` (`381825e`) |
| `21/12 (11:51)` | `hao` | Hào (`24110013`) | Thêm 7 ảnh AWS hạ tầng/Lambda/CloudWatch/Glue (`7a37aa5`) |
| `22/12 (09:21)` | `nguyen` | Nguyên (`24110040`) | Thêm 3 ảnh `s3_processed_check.jpg`, `athena_q05_query.jpg`, `athena_q05_results.jpg` (`eb5c712`) |
| `23/12 (10:25)` | `hao` → `develop` (PR `#7`) | Hào (`24110013`) | Thêm ảnh Logs (`lambda_trigger_logs.png`), Dashboard `1w` (`cloudwatch_dashboard.png`), Cost Explorer `$0.60` (`cost_explorer_week3.png`) & `WORKLOG_WEEK3.md` (`18cee2a`, merge `a1623dc` lúc `10:36`) |
| `23/12 (20:37)` | `nguyen` → `develop` (PR `#8`) → `main` (PR `#9`) | Nguyên (`24110040`) | Thêm 3 ảnh `.png` (Athena `3,475,204 / 31`, `DQ_SUMMARY`, Glue DQDL `69%`), chốt `REPORT_WEEK3.md` & `AI_USAGE_DECLARATION.md` (`1aebb52`, merge `9387883` lúc `20:43` và `ef0c03d` lúc `20:45`) |
| `23/12 (22:02)` | `hao` → `develop` (PR `#10`) → `main` (PR `#11`) | Hào (`24110013`) | Đồng bộ `README.md` (Mục 9 Tuần 3, cleanup đủ 3 stack, sửa sót `w1/`/`w2/`), bổ sung link GitHub & mốc thời gian/hash commit vào `REPORT_WEEK3.md`, `WORKLOG_WEEK2.md`, `WORKLOG_WEEK3.md` (`307a054`, merge `cefc319` lúc `22:04` và `02cfe8c` lúc `22:05`) |

---

## 7. Kế hoạch Tuần 4 (`26/12/2026 – 01/01/2027`) — Theo checklist môn học

| Hạng mục Tuần 4 | Nội dung thực hiện | Minh chứng dự kiến (`evidence/week4/`) |
| :--- | :--- | :--- |
| **Test results and analysis** | Chạy kiểm thử tổng thể end-to-end (31 ngày), tổng hợp số liệu hiệu năng & tối ưu chi phí (CSV vs Parquet NONE/SNAPPY, Partition Pruning); rà soát `architecture_diagram` khớp 100% hạ tầng thực tế | Bảng/biểu đồ tổng hợp, ảnh kết quả kiểm thử tổng thể, `docs/architecture_diagram.png` (cập nhật nếu cần) |
| **Demo video (≤ `10` phút — quay TRƯỚC khi cleanup)** | Quay demo hệ thống đang chạy live trên AWS Console (`us-east-1`), cả 2 thành viên cùng xuất hiện/thuyết minh từng phần kiến trúc, truy vấn, DQDL và CloudWatch Dashboard | Link/file video demo ≤ `10` phút |
| **Cost report (Cost Explorer) & cleanup evidence** | Xuất báo cáo chi phí cuối kỳ từ Cost Explorer theo dịch vụ & tag `Project`/`Owner`; xóa sạch toàn bộ tài nguyên (`datalake-automation` → `datalake-glue` → empty S3 → `datalake-foundation`) và chụp ảnh xác nhận sạch | `cost_explorer_by_service.png`, `cost_explorer_by_tag.png`, `cleanup_stacks_deleted.png`, `cleanup_s3_empty.png` |
| **Final report, AI usage declaration & Đóng gói nộp** | Hoàn thiện báo cáo tổng kết xuất **PDF/DOCX (`15–30` trang, đủ 9 mục chuẩn)**, chốt [`docs/AI_USAGE_DECLARATION.md`](AI_USAGE_DECLARATION.md) (đủ 4 tuần + tổng giờ), đóng gói thư mục `P620_24110013_24110040`, rà 12 ô Pre-Submission Checklist & ôn vấn đáp Authorship Check | `docs/FINAL_REPORT.md` + bản xuất PDF/DOCX, `docs/AI_USAGE_DECLARATION.md`, gói `P620_24110013_24110040` |
| **Worklog Week 4** | Ghi rõ vai trò, công việc theo ngày và số giờ thực tế (≥ `8.0` giờ/SV) | `docs/WORKLOG_WEEK4.md` |

**Bảng phân công Tuần 4 (`26/12/2026 – 01/01/2027`):**

| Thành viên | Nhiệm vụ chính Tuần 4 | Sản phẩm & Minh chứng dự kiến |
| :--- | :--- | :--- |
| **Trịnh Văn Phú Hào** (`24110013`) | Kiểm tra tổng thể hạ tầng & bảo mật (`rebuild_all.sh`, KMS, Lambda, Alarm, Dashboard); rà soát/cập nhật `architecture_diagram` khớp hệ thống thực tế; **quay phần demo live hạ tầng trên AWS (trước khi cleanup)**; xuất Cost Explorer cuối kỳ theo dịch vụ & tag `Project`/`Owner`; dọn sạch tài nguyên (xóa 3 stack + empty S3) và chụp ảnh cleanup | `evidence/week4/`: `cost_explorer_by_service.png`, `cost_explorer_by_tag.png`, `cleanup_s3_empty.png`, `cleanup_stacks_deleted.png`; sơ đồ kiến trúc khớp thực tế; commit ≥ `3` ngày trên nhánh `hao`, đủ ≥ `8.0h` trong `WORKLOG_WEEK4.md` |
| **Lê Đàm Nguyên** (`24110040` – Nhóm trưởng) | Chạy kiểm thử tổng thể dữ liệu `31` ngày (`3,475,204` dòng), tổng hợp bảng/biểu đồ phân tích hiệu năng & tối ưu chi phí (CSV vs Parquet `NONE`/`SNAPPY`); viết `docs/FINAL_REPORT.md` và xuất **PDF/DOCX (`15–30` trang)**; chốt [`docs/AI_USAGE_DECLARATION.md`](AI_USAGE_DECLARATION.md) (đủ 4 tuần + tổng giờ); **quay phần demo dữ liệu/DQDL & ghép video demo ≤ `10` phút** (cả 2 SV cùng thuyết minh); cùng Hào rà 12 ô Pre-Submission Checklist và đóng gói thư mục `P620_24110013_24110040` | `docs/FINAL_REPORT.md` + file PDF/DOCX, `docs/WORKLOG_WEEK4.md`, `docs/AI_USAGE_DECLARATION.md`, video demo ≤ `10` phút, ảnh kết quả test trong `evidence/week4/`, thư mục nộp `P620_24110013_24110040`; commit ≥ `3` ngày trên nhánh `nguyen`, đủ ≥ `8.0h` |

---

## 8. Nhật ký Công việc & Khai báo AI Tuần 3

- **Nhật ký Công việc Tuần 3 (Phụ lục A):** [`docs/WORKLOG_WEEK3.md`](WORKLOG_WEEK3.md) (mỗi thành viên ≥ `8.0` giờ/tuần)
- **Bản khai báo Sử dụng AI (Phụ lục B):** [`docs/AI_USAGE_DECLARATION.md`](AI_USAGE_DECLARATION.md)
