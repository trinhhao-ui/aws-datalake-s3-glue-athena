# Báo cáo Tuần 2 & Kế hoạch Tuần 3

- **Đề tài:** Data Lake on S3 with AWS Glue Crawler and Amazon Athena
- **Môn học:** Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 (2026 – 2027)
- **Giảng viên hướng dẫn:** ThS. Huỳnh Xuân Phụng
- **Nhóm thực hiện:**
  - Sinh viên 1: Trịnh Văn Phú Hào – MSSV: `24110013`
  - Sinh viên 2: Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)
- **Thời gian thực hiện Tuần 2:** `12/12/2026 – 18/12/2026`
- **Số giờ thực tế Tuần 2:** Trịnh Văn Phú Hào (`24110013`): **`8.5` giờ** · Lê Đàm Nguyên (`24110040`): **`8.5` giờ**
- **Báo cáo Tuần 1:** [`README.md`](../README.md)

---

## 1. Công việc đã làm trong Tuần 2

Tiếp phần hạ tầng nền từ Tuần 1 (`datalake-foundation`: khóa KMS `alias/datalake-s3-kms`, S3 bucket `datalake-nyc-taxi-24110013-us-east-1`, Athena Workgroup `datalake-analytics-wg`), sang Tuần 2 nhóm mình làm tiếp phần nạp dữ liệu, quét catalog và thử chuyển sang Parquet:

1. **Đưa 29 ngày dữ liệu CSV lên S3 `raw/`:** Đẩy `29` ngày đầu (`dt=2025-01-01` tới `2025-01-29`, `3,208,359` dòng, `324.53 MiB`) vào `raw/trips/` và file `taxi_zone_lookup.csv` (`10.50 KiB`) vào `raw/zones/`. Vì Bucket Policy từ Tuần 1 chặn upload không đúng CMK nên khi đẩy file phải truyền kèm `--sse aws:kms --sse-kms-key-id <KmsKeyArnOut>`. `2` ngày cuối (`2025-01-30`, `2025-01-31`, `266,845` dòng) vẫn giữ lại ở `data_local/incremental_staging/` để Tuần 3 test nạp tự động.
2. **Tạo Glue Database & chạy Glue Crawler:** Dùng `infrastructure/week2-glue.yaml` tạo database `datalake_nyc_taxi_db` và crawler `nyc-taxi-raw-crawler` chạy bằng `LabRole`. Crawler trỏ riêng 2 đường dẫn `raw/trips/` và `raw/zones/` để không bị gộp nhầm 2 file khác cột thành một bảng, đồng thời bật `CRAWL_NEW_FOLDERS_ONLY` (khi bật chế độ này, Glue bắt buộc cả `UpdateBehavior` và `DeleteBehavior` phải là `LOG`).
3. **Chuyển dữ liệu sang Parquet trên Athena (Engine v3):**
   - Ban đầu nhóm dự định dùng `CTAS` có `external_location` trỏ về `processed/`, nhưng vì Workgroup `datalake-analytics-wg` đang bật `EnforceWorkGroupConfiguration: true` nên Athena chặn `external_location` trong `CTAS` (nếu bỏ `external_location` thì bảng lại bị lưu vào `athena-results/` và sẽ bị Lifecycle xóa sau 14 ngày). Do đó nhóm đổi sang **`CREATE EXTERNAL TABLE ... STORED AS PARQUET LOCATION 's3://.../processed/...'` rồi `INSERT INTO`**, vừa giữ được khóa giới hạn `1 GB` & `SSE-KMS` của Workgroup, vừa lưu file Parquet đúng thư mục `processed/`.
   - Lúc kiểm tra file tạo ra trên S3 bằng Python (`pyarrow`), nhóm phát hiện ghi `'parquet.compression'='UNCOMPRESSED'` bị Athena Engine v3 tự chuyển về `GZIP` (`56.36 MiB`). Nhóm thử lại trên bảng test và thấy phải ghi `'parquet.compression'='NONE'` mới ra đúng Parquet không nén (`UNCOMPRESSED`, `92.40 MiB`), nên đã xóa thư mục cũ và tạo lại bảng chuẩn (`92.40 MiB` cho không nén và `69.13 MiB` cho Snappy).
4. **Chạy 16 câu SQL & đo lượng dữ liệu quét:** Chạy 6 câu đối chứng (`Q00a`–`Q00f`) và 10 câu SQL phân tích (`Q01`–`Q10` dùng `JOIN`, `CTE`, Window Function, lọc phân vùng `dt`) bằng script `scripts/benchmark_athena_week2.py`, ghi lại cả `Data scanned` thực tế lẫn mức tính phí tối thiểu `10 MB/query` của Athena.

---

## 2. Hướng dẫn chạy & kiểm tra (Tuần 2)

### 2.1. Upload 29 ngày CSV và file `zones` lên S3

```bash
bash scripts/upload_week2_raw.sh datalake-foundation us-east-1 data_local/raw
```

### 2.2. Tạo Glue Database và chạy Glue Crawler

```bash
aws cloudformation deploy \
  --region us-east-1 \
  --stack-name datalake-glue \
  --template-file infrastructure/week2-glue.yaml \
  --tags \
    Project=DataLake-S3-Glue-Athena \
    Owner=24110013-24110040

aws glue start-crawler --region us-east-1 --name nyc-taxi-raw-crawler
aws glue get-crawler --region us-east-1 --name nyc-taxi-raw-crawler \
  --query "Crawler.{State:State,LastCrawl:LastCrawl}" --output json
```

### 2.3. Chuyển Parquet (`DDL + INSERT INTO`) & chạy bộ câu SQL trên Athena

1. Mở Athena Console (`us-east-1`), chọn Workgroup `datalake-analytics-wg` và Database `datalake_nyc_taxi_db`.
2. Chạy lần lượt các lệnh trong [`sql/00_ctas_parquet.sql`](../sql/00_ctas_parquet.sql) để tạo 2 bảng Parquet và đếm lại cho khớp `3,208,359` dòng / `29` ngày trên cả 3 bảng.
3. Chạy bộ 16 câu SQL trong [`sql/01_analytics_queries.sql`](../sql/01_analytics_queries.sql) để xuất bảng đo sang CSV:

```bash
# Trên Windows PowerShell (dùng .venv đã cài boto3):
.\.venv\Scripts\python.exe scripts/benchmark_athena_week2.py \
  --region us-east-1 \
  --workgroup datalake-analytics-wg \
  --database datalake_nyc_taxi_db \
  --sql-file sql/01_analytics_queries.sql \
  --output-csv evidence/week2/benchmark_results.csv
```

---

## 3. Kết quả triển khai & Minh chứng Tuần 2

### 3.1. So sánh dung lượng 3 định dạng (`29` ngày đầu)

| Bảng / Định dạng | Thư mục trên S3 | Số dòng | Số file | Dung lượng (`MiB`) | Giảm so với CSV |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `trips` (CSV gốc) | `raw/trips/` | `3,208,359` | `29` | `324.53` *(+ `0.01` zones)* | `0%` (Mốc gốc) |
| `trips_parquet_uncompressed` (`NONE`) | `processed/parquet_uncompressed/` | `3,208,359` | `58` | `92.40` | `-71.53%` |
| `trips_parquet_snappy` (`SNAPPY`) | `processed/parquet_snappy/` | `3,208,359` | `58` | `69.13` | `-78.70%` |

### 3.2. Kết quả đo `Data scanned` giữa CSV và Parquet

| Câu truy vấn | Kịch bản test | Data scanned thực tế (`MiB`) | Billed (`MiB`, tối thiểu `10`) | Thời gian chạy (`ms`) | Chi phí ước tính (`USD`) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan` | Quét toàn bộ CSV | `324.533` | `324.53` | `1,675` | `$0.001547` |
| `Q00b_parquet_uncomp_full_scan` | Quét toàn bộ Parquet không nén | `13.060` | `13.06` | `1,364` | `$0.000062` |
| `Q00c_parquet_snappy_full_scan` | Quét toàn bộ Parquet Snappy | `11.479` | `11.48` | `1,114` | `$0.000055` |
| `Q00d_csv_partition_1day` | Lọc 1 ngày `2025-01-16` trên CSV | `14.023` | `14.02` | `952` | `$0.000067` |
| `Q00e_parquet_uncomp_partition_1day` | Lọc 1 ngày `2025-01-16` trên Parquet không nén | `0.551` | `10.00` | `637` | `$0.000048` |
| `Q00f_parquet_snappy_partition_1day` | Lọc 1 ngày `2025-01-16` trên Parquet Snappy | `0.491` | `10.00` | `590` | `$0.000048` |

Nhìn từ số liệu đo thực tế: chuyển từ CSV sang Parquet Snappy giúp giảm dung lượng lưu trữ từ `324.53 MiB` xuống còn `69.13 MiB` (giảm `78.70%`), và khi chạy quét toàn bảng lượng dữ liệu phải đọc giảm từ `324.533 MiB` xuống `11.479 MiB` (giảm `96.46%`) nhờ Parquet chỉ đọc đúng các cột có trong câu `SELECT` thay vì đọc cả dòng như CSV. Khi lọc thêm điều kiện ngày `WHERE dt = '2025-01-16'`, lượng quét thực tế tụt xuống còn `0.491 MiB` (`590 ms`, giảm `99.85%` so với full scan CSV); vì Athena tính mức tối thiểu `10 MB/query` nên chi phí thực trả là `$0.000048`/câu, tổng cả 16 câu SQL chạy hết khoảng `~$0.0027`, khá an toàn so với hạn mức `$50` của Lab.

### 3.3. Bộ 10 câu SQL phân tích (`trips_parquet_snappy`)

| Câu | Nội dung chính | Kết quả thực tế ghi nhận |
| :---: | :--- | :--- |
| `Q01` | Tổng số chuyến, số khách, doanh thu theo từng ngày | Quét `17.16 MiB` (`1.63 s`): ngày `01/01` có `90,188` chuyến (`$2,291,683`), ngày `04/01` đạt `97,804` chuyến (`$2,488,944.14`) |
| `Q02` | Giờ cao điểm trong ngày và thời gian trung bình mỗi chuyến | Quét `48.03 MiB` (`1.42 s`): khung `0h` ghi nhận `89,076` chuyến (TB `13.82 phút`), giảm thấp nhất lúc `4h` sáng (`19,141` chuyến) |
| `Q03` | Top 10 khu vực đón khách nhiều nhất (`JOIN` với `zones`) | Quét `13.77 MiB` (`1.64 s`): `Manhattan - Midtown Center` nhiều chuyến nhất (`156,310` chuyến), còn `JFK Airport` đứng đầu doanh thu trong top (`$9,953,049.95`) |
| `Q04` | Top 10 tuyến đường đón – trả khách phổ biến nhất | Quét `17.85 MiB` (`2.54 s`): tuyến đông nhất là `Upper East Side South → Upper East Side North` (`22,836` chuyến, TB `$15.20`) |
| `Q05` | Tỷ trọng doanh thu theo từng quận (`CTE` + `RANK()`) | Quét `9.59 MiB` (`1.41 s`): `Manhattan` chiếm `75.05%` doanh thu (`2,848,715` chuyến), `Queens` `22.00%`, `Brooklyn` `1.99%` |
| `Q06` | Trung bình trượt 7 ngày và doanh thu cộng dồn | Quét `6.46 MiB` (`1.07 s`): doanh thu cộng dồn sau 5 ngày đầu đạt `$11,808,104.83`, trung bình trượt ngày `05/01` là `88,740` chuyến/ngày |
| `Q07` | Tỷ lệ tiền tip theo hình thức thanh toán | Quét `9.67 MiB` (`1.46 s`): `Credit card` có `2,262,438` chuyến với tip TB `26.8%` (`$4.11`), còn `Cash` (`365,765` chuyến) ghi nhận `0.0%` tip |
| `Q08` | So sánh lượng chuyến ngày thường với cuối tuần | Quét `33.75 MiB` (`1.93 s`): ngày thường (`21` ngày) TB `110,922` chuyến/ngày (`$26.07`), cuối tuần (`8` ngày) TB `109,874` chuyến/ngày (`$24.52`) |
| `Q09` | Chuyến đi sân bay trong tuần cao điểm (`13/01 – 19/01`) | Quét `3.93 MiB` (`1.53 s`): `JFK Airport` `29,744` chuyến (`$2,153,070.54`), `LaGuardia Airport` `19,245` chuyến (`$1,248,079.08`) |
| `Q10` | Xếp hạng doanh thu theo `VendorID` & đếm dòng bất thường | Quét `19.42 MiB` (`1.21 s`): `VendorID=2` đứng đầu doanh thu hằng ngày; ngày `20/01` có `5,445` dòng bất thường để Tuần 3 đưa vào kiểm tra Data Quality |

### 3.4. Danh sách ảnh chụp & file minh chứng (`evidence/week2/`)

Mỗi ảnh chụp full màn hình AWS Console đều giữ nguyên thanh tiêu đề hiển thị rõ **Account ID (`0567-4580-1691`)**, **Region (`us-east-1`)** và **đồng hồ ngày giờ** trên máy.

| STT | File | Nội dung | Link trên GitHub |
| :---: | :--- | :--- | :--- |
| 01 | `s3_raw_partitions.png` | S3 `raw/trips/` (`29` ngày `dt=...`) và `raw/zones/` có mã hóa `SSE-KMS` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/s3_raw_partitions.png |
| 02 | `cfn_glue_stack.png` | Stack `datalake-glue` trạng thái `CREATE_COMPLETE` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/cfn_glue_stack.png |
| 03 | `glue_crawler_run.png` | Crawler `nyc-taxi-raw-crawler` chạy xong (`Completed`, `42 s`, `0.121` DPU-hours) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/glue_crawler_run.png |
| 04 | `glue_catalog_tables.png` | 2 bảng `trips` (`29` partitions) và `zones` trong Glue Catalog | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/glue_catalog_tables.png |
| 05 | `athena_ctas_parquet.png` | Lịch sử `INSERT INTO` tạo 2 bảng Parquet (`NONE` & `SNAPPY`) `Completed` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/athena_ctas_parquet.png |
| 06 | `s3_processed_sizes.png` | S3 Calculate total size `processed/`: `parquet_snappy/` (`69.1 MB`) & `parquet_uncompressed/` (`92.4 MB`) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/s3_processed_sizes.png |
| 07 | `athena_row_check.png` | Kết quả đếm `3,208,359` dòng / `29` ngày khớp cả 3 lớp (`raw_csv`, `parquet_uncompressed`, `parquet_snappy`) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/athena_row_check.png |
| 08 | `athena_queries_sample.png` | Ảnh chạy mẫu câu SQL phân tích (`Q05` CTE + Window Function) trên Athena | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/athena_queries_sample.png |
| 09 | `benchmark_results.csv` | Kết quả `Data scanned`, `Billed` và thời gian chạy 16 câu SQL xuất từ script | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week2/benchmark_results.csv |

**Các file mã nguồn & SQL Tuần 2:**
- CloudFormation Glue & Script upload: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/infrastructure/week2-glue.yaml | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/upload_week2_raw.sh
- Bộ SQL & Benchmark: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/sql/00_ctas_parquet.sql | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/sql/01_analytics_queries.sql | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/benchmark_athena_week2.py

---

## 4. Nhật ký Công việc & Khai báo AI Tuần 2

- **Nhật ký Công việc Tuần 2 (Phụ lục A):** [`docs/WORKLOG_WEEK2.md`](WORKLOG_WEEK2.md) (`Hào: 8.5 giờ` · `Nguyên: 8.5 giờ`)
- **Bản khai báo Sử dụng AI & Phân công đóng góp chung (Phụ lục B):** [`docs/AI_USAGE_DECLARATION.md`](AI_USAGE_DECLARATION.md)

---

## 5. Kế hoạch & Phân công Tuần 3 (`19/12/2026 – 25/12/2026`)

1. **Nối tự động S3 Event → Lambda → Glue Crawler & nạp tiếp 2 ngày cuối:** Viết hàm Lambda (`Python 3.11`, dùng `LabRole`) để khi có file `.csv` mới đưa vào `raw/trips/` thì tự gọi chạy Glue Crawler (có bắt lỗi bỏ qua nếu Crawler đang chạy dở). Sau đó đẩy nốt 2 ngày giữ lại (`2025-01-30`, `2025-01-31`) lên S3 để test luồng chạy tự động từ đầu tới cuối, rồi dùng `INSERT INTO` nạp tiếp vào `trips_parquet_snappy` (đếm lại đủ `3,475,204` dòng / `31` ngày) và chạy Glue Data Quality (`DQDL`) kèm SQL kiểm lỗi trên Athena.
2. **Rà soát bảo mật & quyền truy cập:** Kiểm tra lại toàn bộ luồng nạp thêm và ghi Parquet đều phải dùng đúng khóa KMS CMK + Bucket Policy, không ghi cứng secret hay key trong code Lambda (chỉ truyền tên Crawler qua biến môi trường và chạy bằng `LabRole`). Vì hệ thống chạy hoàn toàn bằng dịch vụ Serverless (S3, Lambda, Glue, Athena), không mở EC2 hay VPC nên không cần cấu hình Security Group mở port mạng (cũng tránh phát sinh phí NAT Gateway trong Learner Lab).
3. **Theo dõi CloudWatch & script dựng lại hệ thống:** Tạo Dashboard trên CloudWatch để xem chung số lần chạy/lỗi của Lambda (`Invocations`, `Errors`, `Duration`) và dung lượng quét của Athena (`ProcessedBytes`), đặt Alarm báo khi Lambda lỗi (`Errors > 0`) và xem lại chi phí trên Cost Explorer theo tag. Đưa phần Lambda + Alarm + Dashboard vào file CloudFormation `week3-automation.yaml`, kèm script dựng lại toàn bộ từ Tuần 1 đến Tuần 3 và ghi đủ `docs/WORKLOG_WEEK3.md`.

| Thành viên | Nhiệm vụ chính Tuần 3 | Sản phẩm & Minh chứng dự kiến |
| :--- | :--- | :--- |
| **Trịnh Văn Phú Hào** (`24110013`) | Viết file YAML (`week3-automation.yaml`), code Lambda (`LabRole`, không chứa secret) & gắn S3 Event; upload 2 ngày holdout (`2025-01-30`, `2025-01-31`) test chạy tự động; dựng CloudWatch Dashboard + Alarm; viết script chạy lại toàn bộ hệ thống & xem Cost Explorer | File YAML/code Lambda, script dựng lại hệ thống, ảnh Dashboard/Alarm/Logs & Cost Explorer (rõ Account ID, Region, giờ) vào `evidence/week3/`, commit nhánh `hao` |
| **Lê Đàm Nguyên** (`24110040` – Nhóm trưởng) | Chạy `INSERT INTO` nạp 2 ngày mới vào Parquet Snappy (đếm đủ `3,475,204` dòng / `31` ngày) vẫn đảm bảo mã hóa `SSE-KMS`; chạy Glue Data Quality (`DQDL`) & viết SQL kiểm lỗi đối chiếu; tổng hợp báo cáo & `WORKLOG_WEEK3.md` | Câu SQL `INSERT INTO` & kiểm lỗi trong `sql/`, ảnh DQDL & Athena (rõ Account ID, Region, giờ) vào `evidence/week3/`, báo cáo & Worklog Tuần 3, commit nhánh `nguyen` |

---

## 6. Ghi chú xử lý nhận xét GVHD (Tuần 1 & Tuần 2)

- **Thống nhất naming minh chứng:** Đã đổi tên `evidence/w1/` → `evidence/week1/`, `evidence/w2/` → `evidence/week2/` (bằng `git mv`, giữ nguyên lịch sử commit cũ `c8d4757`, `2589181`, `04b868d`) và tạo sẵn `evidence/week3/` dùng thống nhất đến tuần cuối. Toàn bộ đường dẫn trong báo cáo, worklog và script đã cập nhật đồng bộ.
- **Nhịp commit Tuần 3:** Sẽ chia commit tối thiểu `3` ngày khác nhau trong khung `19/12–25/12/2026` theo đúng tiến độ làm việc thật (xem [`docs/REPORT_WEEK3.md`](REPORT_WEEK3.md)).
- **Số giờ thực tế:** Tiếp tục ghi rõ số giờ từng thành viên và worklog theo ngày ngay đầu báo cáo website.
