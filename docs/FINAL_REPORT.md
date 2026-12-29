# BÁO CÁO TỔNG KẾT ĐỒ ÁN MÔN HỌC ĐIỆN TOÁN ĐÁM MÂY

**Đề tài `P620`: Data Lake on Amazon S3 with AWS Glue Crawler and Amazon Athena**

| Thông tin | Chi tiết |
| :--- | :--- |
| **Môn học / Lớp** | Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 (2026 – 2027) |
| **Mã & Tên đề tài** | `P620` – Data Lake on S3 with AWS Glue Crawler and Amazon Athena |
| **Giảng viên hướng dẫn** | ThS. Huỳnh Xuân Phụng |
| **Sinh viên 1** | Trịnh Văn Phú Hào – MSSV: `24110013` |
| **Sinh viên 2 (Nhóm trưởng)** | Lê Đàm Nguyên – MSSV: `24110040` |
| **Thời gian thực hiện** | `08/12/2026 – 01/01/2027` (4 tuần) |
| **Môi trường AWS** | AWS Academy Learner Lab · Account ID `0567-4580-1691` · Region `us-east-1` · IAM `LabRole` |
| **Kho mã nguồn GitHub** | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena |
| **Thư mục đóng gói nộp** | `P620_24110013_24110040` |

---

## 1. Giới thiệu (Introduction)

### 1.1. Bối cảnh và bài toán

Trong các hệ thống phân tích dữ liệu hiện đại, dữ liệu thô phát sinh theo từng ngày thường được lưu dưới dạng văn bản (`CSV`, `JSON`) có dung lượng lớn, khó kiểm soát chất lượng schema và tốn kém nếu truy vấn trực tiếp toàn bảng. Việc vận hành cụm máy chủ cơ sở dữ liệu truyền thống hoặc cụm Hadoop/Spark chạy liên tục trên EC2 đòi hỏi chi phí cố định cao, phức tạp trong quản trị mạng/bảo mật và không phù hợp với môi trường ngân sách giới hạn.

Đề tài **`P620` – Data Lake on S3 with AWS Glue Crawler and Amazon Athena** giải quyết bài toán trên bằng một kiến trúc **Serverless Event-Driven Data Lake** hoàn toàn trên AWS: tách lớp lưu trữ (Amazon S3) khỏi lớp siêu dữ liệu (AWS Glue Data Catalog) và lớp truy vấn phân tích theo nhu cầu (Amazon Athena), kết hợp tự động hóa nạp tăng trưởng (S3 Event Notification + AWS Lambda), kiểm soát chất lượng dữ liệu (AWS Glue Data Quality – DQDL), bảo mật mã hóa đầu–cuối (AWS KMS CMK + S3 Bucket Policy) và giám sát tập trung (Amazon CloudWatch).

### 1.2. Mục tiêu và phạm vi theo Đề tài P620

Nhóm triển khai đầy đủ **4 nhóm sản phẩm yêu cầu (Expected Products)** của Đề tài `620` trong phạm vi bộ dữ liệu mở **NYC Yellow Taxi Trip Records tháng 01/2025** (tổng dung lượng `< 5 GB`):

1. **Xây dựng Data Lake phân vùng theo ngày (`dt=YYYY-MM-DD`) & tự động hóa nạp tăng trưởng:** Tách dữ liệu theo ngày lên S3 `raw/`, tự động phát hiện phân vùng mới bằng S3 Event → Lambda → Glue Crawler (`CRAWL_NEW_FOLDERS_ONLY`), chuyển đổi sang định dạng cột Apache Parquet (`NONE` và `SNAPPY`) tại `processed/` và truy vấn phân tích bằng bộ `10+` câu SQL trên Athena.
2. **Kiểm tra chất lượng dữ liệu (Data Quality Checks):** Xây dựng bộ `13` luật **AWS Glue Data Quality (`DQDL`)** kết hợp truy vấn SQL kiểm lỗi đối chiếu (`DQ_SUMMARY`) trên Athena để phát hiện và báo cáo trung thực các dòng vi phạm quy tắc nghiệp vụ.
3. **Phân tích tối ưu hóa chi phí (Cost Optimization Analysis):** Đo đạc thực tế dung lượng lưu trữ S3, `Data scanned`, `Billed` (xét sàn tính phí tối thiểu `10 MB/query` của Athena), thời gian thực thi và chi phí mỗi truy vấn giữa `CSV`, `Parquet NONE` và `Parquet SNAPPY` (cả full scan lẫn partition pruning 1 ngày).
4. **Tăng cường bảo mật & Đánh giá quyền tối thiểu (Security Hardening & Least-Privilege Review):** Áp dụng mã hóa phía máy chủ bằng khóa KMS CMK tự quản lý (`SSE-KMS` + `S3 Bucket Key`), S3 Bucket Policy chặn upload không mã hóa/sai khóa/HTTP, kiểm thử bảo mật `3/3` kịch bản trên CloudShell, và lập tài liệu đánh giá quyền tối thiểu (Least-Privilege Review) cho Athena và Glue trong điều kiện `LabRole`.

### 1.3. Tổng quan bộ dữ liệu NYC Yellow Taxi (`01/2025`)

- **Nguồn dữ liệu:** NYC Taxi & Limousine Commission (TLC) Open Data (`yellow_tripdata_2025-01.parquet` và bảng tra cứu khu vực `taxi_zone_lookup.csv`).
- **Tiền xử lý local (`scripts/prepare_nyc_taxi_data.py`):**
  - Đọc `3,475,226` bản ghi gốc, loại bỏ `22` bản ghi ghi nhầm thời gian sang tháng khác → giữ lại chính xác **`3,475,204` dòng** thuộc tháng `2025-01` (`20` cột dữ liệu + cột phân vùng `dt`).
  - Chuẩn hóa các cột số nguyên có giá trị `NULL` bằng kiểu `Int64` (tránh pandas ép thành `1.0`) và xử lý dấu phẩy trong tên khu vực ở `taxi_zone_lookup.csv` để tránh lệch cột CSV.
  - Chia thành **`29` ngày nạp ban đầu** (`dt=2025-01-01` đến `2025-01-29`: `3,208,359` dòng, `324.53 MiB` CSV) để xây dựng nền tảng ở Tuần 2 và **`2` ngày giữ lại (Holdout / Incremental Staging)** (`2025-01-30`: `133,266` dòng; `2025-01-31`: `133,579` dòng; tổng `266,845` dòng) để kiểm thử luồng tự động hóa Tuần 3 và kiểm thử tổng thể `31` ngày ở Tuần 4. Tổng dung lượng CSV cả `31` ngày là **`351.46 MiB`** (`< 5 GB`).

---

## 2. Kiến trúc hệ thống (Architecture)

### 2.1. Sơ đồ kiến trúc tổng thể

![Hình 2.1 – Sơ đồ kiến trúc Serverless Event-Driven Data Lake trên AWS (us-east-1)](docs/architecture_diagram.png)

Toàn bộ hạ tầng vận hành trong **Region `us-east-1` (N. Virginia)** dưới tài khoản Learner Lab `0567-4580-1691`, sử dụng thống nhất một S3 bucket (`datalake-nyc-taxi-24110013-us-east-1`) chia thành 3 vùng logic: `raw/` (CSV gốc), `processed/` (Parquet tối ưu truy vấn) và `athena-results/` (kết quả truy vấn tạm có Lifecycle xóa sau `14` ngày).

### 2.2. Diễn giải luồng dữ liệu đầu–cuối (`(1)` – `(9)`)

1. **`(1)` Nạp dữ liệu vào S3 Raw Zone:** Dữ liệu chuyến xe CSV đã phân vùng theo ngày được đẩy qua HTTPS kèm mã hóa `SSE-KMS` (chỉ định đúng ARN khóa CMK) vào `raw/trips/dt=YYYY-MM-DD/trips.csv` cùng bảng danh mục `raw/zones/taxi_zone_lookup.csv`.
2. **`(2)` Bắt sự kiện file mới trên S3:** Khi có file `.csv` mới ghi vào tiền tố `raw/trips/`, S3 phát sự kiện `s3:ObjectCreated:*` kích hoạt hàm AWS Lambda.
3. **`(3)` Kích hoạt Glue Crawler qua Lambda:** Vì S3 Event Notification không gọi trực tiếp được Glue Crawler, hàm Lambda `nyc-taxi-trigger-crawler` (`Python 3.11`, `LabRole`) lọc đúng tiền tố/hậu tố và gọi API `glue:StartCrawler`, đồng thời bắt `CrawlerRunningException` để bỏ qua an toàn khi nhiều file được đẩy lên cùng lúc.
4. **`(4)` Quét tách riêng 2 S3 Targets:** AWS Glue Crawler `nyc-taxi-raw-crawler` quét riêng 2 nhánh `raw/trips/` và `raw/zones/` (tránh gộp nhầm 2 tập tin khác schema thành một bảng lỗi), sử dụng chế độ `CRAWL_NEW_FOLDERS_ONLY` để các lần chạy tăng trưởng chỉ quét thư mục ngày mới.
5. **`(5)` Cập nhật Glue Data Catalog:** Crawler ghi nhận bảng `trips` (kèm danh sách phân vùng `dt`), bảng `zones` và schema vào cơ sở dữ liệu `datalake_nyc_taxi_db`.
6. **`(6)` Đánh giá chất lượng dữ liệu (Data Quality):** AWS Glue Data Quality thực thi bộ `13` luật `DQDL` trên bảng `trips_parquet_snappy` và xuất điểm chất lượng kèm danh sách rule vi phạm; song song đối chiếu bằng truy vấn SQL kiểm lỗi trên Athena.
7. **`(7)` Đọc metadata vào Amazon Athena:** Workgroup `datalake-analytics-wg` (Engine v3, khóa trần `1 GiB`/query) đọc siêu dữ liệu bảng và danh sách phân vùng trực tiếp từ Glue Data Catalog.
8. **`(8)` Chuyển đổi Parquet & Truy vấn theo phân vùng:** Athena thực thi `CREATE EXTERNAL TABLE` trỏ thẳng `processed/` kết hợp `INSERT INTO` để chuyển đổi dữ liệu sang `trips_parquet_uncompressed` (`NONE`) và `trips_parquet_snappy` (`SNAPPY`), sau đó thực thi bộ truy vấn phân tích có Partition Pruning. Mọi kết quả truy vấn đều tự động mã hóa `SSE-KMS` và ghi về `athena-results/`.
9. **`(9)` Xuất số liệu & Trực quan hóa chi phí:** Script Python (`boto3`, `pandas`, `matplotlib`) thu thập thống kê `DataScannedInBytes`, `Billed`, `EngineExecutionTimeInMillis` và vẽ biểu đồ so sánh chi phí CSV vs Parquet cũng như xu hướng 31 ngày NYC Taxi.

### 2.3. Lựa chọn dịch vụ AWS và lý do

| Dịch vụ AWS | Vai trò cụ thể | Lý do lựa chọn & So sánh phương án thay thế |
| :--- | :--- | :--- |
| **Amazon S3** | Lưu trữ 3 vùng `raw/`, `processed/`, `athena-results/` | Độ bền `99.999999999%` qua tối thiểu 3 AZ, chi phí rẻ (`~$0.023/GB-tháng`), hỗ trợ S3 Bucket Key, Lifecycle và Event Notification; tiết kiệm hơn nhiều so với EBS/HDFS trên EC2 |
| **AWS KMS (CMK)** | Quản lý khóa đối xứng `alias/datalake-s3-kms` | Đáp ứng bắt buộc mã hóa `SSE-KMS` bằng CMK của Đề tài `620`, cho phép giới hạn chính sách khóa tới `LabRole` và kiểm soát bằng S3 Bucket Policy |
| **AWS Glue Crawler & Data Catalog** | Tự động quét schema & phân vùng ngày `dt` | Không cần bảo trì cụm Hive Metastore; `CRAWL_NEW_FOLDERS_ONLY` rút ngắn thời gian chạy tăng trưởng, tiết kiệm DPU-hours |
| **AWS Glue Data Quality** | Đánh giá bộ `13` luật `DQDL` trên Catalog | Tích hợp trực tiếp với Glue Data Catalog, không cần triển khai framework ngoài như Great Expectations trên EC2/EMR |
| **AWS Lambda (`Python 3.11`)** | Trung gian nhận S3 Event và gọi `StartCrawler` | Serverless trả tiền theo mili-giây (`$0.00` thực tế), chạy hoàn toàn trên `LabRole`, xử lý idempotent khi upload song song |
| **Amazon Athena (Engine v3)** | ETL nhẹ (`DDL + INSERT INTO`) và truy vấn SQL | Không cần mở cụm Spark/EMR hay Redshift, trả theo dữ liệu quét (`$5/TB`), Workgroup khóa trần `1 GiB`/query chống cháy ngân sách |
| **Amazon CloudWatch** | Logs Lambda, Alarm `Errors > 0`, Cost Dashboard | Theo dõi vận hành đầu–cuối và hiển thị trực quan bảng chi phí CSV vs Parquet cùng metric Lambda/Athena |
| **AWS CloudFormation** | Khai báo toàn bộ hạ tầng dưới dạng 3 stack YAML | Đảm bảo tái dựng 100% hệ thống (`scripts/rebuild_all.sh`), gắn thẻ đồng nhất `Project`/`Owner` và dọn sạch nhanh (`scripts/cleanup_all.sh`) |

### 2.4. Cân nhắc giới hạn AWS Academy Learner Lab, Tính sẵn sàng và Chi phí

- **Tuân thủ giới hạn Learner Lab:** Chỉ dùng `us-east-1`; không tạo mới IAM User/Role/Group mà sử dụng `LabRole` có sẵn; kiến trúc 100% Serverless nên dùng `0` EC2 instance / `0` vCPU / `0` NAT Gateway (tránh chạm giới hạn `9` EC2 / `32` vCPU và tránh rò rỉ phí NAT theo giờ); Glue Crawler chạy tuần tự tuân thủ `concurrency = 1`; Lambda không vượt quá `10` thực thi đồng thời; do Learner Lab chặn đăng ký Amazon QuickSight nên nhóm trực quan hóa biểu đồ cục bộ bằng Python (`matplotlib`).
- **Tính sẵn sàng & chịu lỗi:** S3, KMS, Lambda, Glue và Athena đều là dịch vụ quản lý đa AZ (Multi-AZ) do AWS vận hành, không tồn tại điểm lỗi đơn (Single Point of Failure) cấp máy ảo.
- **Bảo vệ ngân sách `$50`:** Áp dụng đồng thời 5 chốt chặn chi phí: S3 Bucket Key (giảm ~99% lời gọi KMS), S3 Lifecycle (14 ngày cho `athena-results/`, 1 ngày hủy multipart lỗi), Athena Workgroup `BytesScannedCutoffPerQuery = 1 GiB`, nén Parquet `SNAPPY` + phân vùng ngày, và luôn bấm **End Lab** sau mỗi phiên làm việc.

---

## 3. Triển khai từng bước trên AWS (Implementation — Tuần 1 đến Tuần 4)

Toàn bộ hạ tầng được quản trị bằng **Infrastructure as Code (3 stack CloudFormation)** và lưu trữ phiên bản trên GitHub theo mô hình 4 nhánh (`main`, `develop`, `hao`, `nguyen`), đảm bảo khả năng tái dựng từ đầu bằng `bash scripts/rebuild_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1`.

### 3.1. Tuần 1 (`08/12 – 11/12/2026`): Hạ tầng nền & Chuẩn bị dữ liệu

1. **Triển khai stack `datalake-foundation` (`infrastructure/week1-foundation.yaml`):**
   - Khởi tạo khóa KMS CMK `alias/datalake-s3-kms` (`b153dc04-e8c3-47af-a7f3-4e533124da04`, `PendingWindowInDays: 7`) cấp quyền sử dụng mật mã cho `LabRole`.
   - Khởi tạo S3 Bucket `datalake-nyc-taxi-24110013-us-east-1` bật đủ 4 cờ `Block Public Access`, `BucketOwnerEnforced`, mã hóa mặc định `SSE-KMS` + `BucketKeyEnabled: true`, 2 rule Lifecycle và gắn 3 luật `Explicit Deny` trong Bucket Policy.
   - Khởi tạo Athena Workgroup `datalake-analytics-wg` (`Athena engine version 3`, `EnforceWorkGroupConfiguration: true`, `BytesScannedCutoffPerQuery: 1073741824`, `SSE_KMS`, bật `PublishCloudWatchMetricsEnabled`).
   - Gắn đồng nhất 2 tag `Project=DataLake-S3-Glue-Athena` và `Owner=24110013-24110040`.
2. **Kiểm thử bảo mật Tuần 1 (`scripts/verify_week1_security.sh`):** Chạy 3 bài test thực tế trên AWS CloudShell → đạt `3/3` (từ chối `AccessDenied` khi thiếu mã hóa hoặc dùng `aws/s3`; cho phép upload khi truyền đúng CMK ARN và xác nhận `BucketKey: True`).
3. **Chuẩn bị dữ liệu local (`scripts/prepare_nyc_taxi_data.py`):** Tách `3,475,204` dòng thành `29` ngày ban đầu + `2` ngày holdout (`351.46 MiB`), xuất `evidence/week1/dataset_manifest.json`.

![Hình 3.1 – Stack datalake-foundation UPDATE_COMPLETE trên AWS CloudFormation](evidence/week1/cfn_stack.png)

![Hình 3.2 – Cấu hình bảo mật S3 Block Public Access và Bucket Policy (3 luật Explicit Deny)](evidence/week1/s3_permissions.png)

![Hình 3.3 – Kiểm thử 3/3 kịch bản bảo mật S3/KMS thành công trên CloudShell](evidence/week1/security_probe.png)

### 3.2. Tuần 2 (`12/12 – 18/12/2026`): Nạp dữ liệu Raw, Glue Crawler & Chuyển đổi Parquet

1. **Upload `29` ngày CSV + `zones` (`scripts/upload_week2_raw.sh`):** Đẩy `30/30` tệp (`324.54 MiB`) lên `raw/trips/` và `raw/zones/` kèm cờ `--sse aws:kms --sse-kms-key-id <KmsKeyArnOut>`, xác nhận qua `head-object` toàn bộ tệp đều mã hóa CMK với `BucketKey=True`.
2. **Triển khai stack `datalake-glue` (`infrastructure/week2-glue.yaml`):** Tạo Glue Database `datalake_nyc_taxi_db` và Glue Crawler `nyc-taxi-raw-crawler` (`LabRole`, 2 `S3Targets` tách riêng `raw/trips/` và `raw/zones/`, `RecrawlBehavior: CRAWL_NEW_FOLDERS_ONLY`, `UpdateBehavior: LOG`, `DeleteBehavior: LOG`).
3. **Chạy Crawler lần đầu:** Hoàn tất trong **`42` giây** (`0.121` DPU-hours), tự động sinh bảng `trips` (`29` phân vùng `dt`) và `zones` trong Glue Data Catalog.
4. **Chuyển đổi sang 2 bảng Parquet (`sql/00_ctas_parquet.sql`):** Sử dụng `CREATE EXTERNAL TABLE` trỏ thẳng về `processed/parquet_uncompressed/` (`'parquet.compression'='NONE'`) và `processed/parquet_snappy/` (`'parquet.compression'='SNAPPY'`) kết hợp `INSERT INTO ... SELECT TRY_CAST(...)`. Đối chiếu đủ **`3,208,359` dòng / `29` ngày** trên cả 3 lớp (`324.53 MiB` CSV → `92.40 MiB` Parquet NONE → `69.13 MiB` Parquet SNAPPY).
5. **Benchmark bộ `16` truy vấn SQL (`sql/01_analytics_queries.sql` & `scripts/benchmark_athena_week2.py`):** `16/16` truy vấn đạt `SUCCEEDED`, xuất `evidence/week2/benchmark_results.csv`.

![Hình 3.4 – AWS Glue Crawler hoàn tất trong 42 giây và tạo đủ 2 bảng trong Data Catalog](evidence/week2/glue_crawler_run.png)

![Hình 3.5 – Đối chiếu dung lượng S3 lớp processed/ giữa Parquet NONE (92.4 MB) và SNAPPY (69.1 MB)](evidence/week2/s3_processed_sizes.png)

![Hình 3.6 – Đối chiếu khớp 3,208,359 dòng / 29 ngày trên cả 3 lớp lưu trữ ở Tuần 2](evidence/week2/athena_row_check.png)

### 3.3. Tuần 3 (`19/12 – 25/12/2026`): Tự động hóa Event-Driven, Data Quality & Giám sát

1. **Triển khai stack `datalake-automation` (`infrastructure/week3-automation.yaml`):**
   - Tạo hàm Lambda `nyc-taxi-trigger-crawler` (`Python 3.11`, `LabRole`, timeout `30s`, RAM `128 MB`, cấu hình qua biến môi trường `CRAWLER_NAME`, `EXPECTED_PREFIX`, `EXPECTED_SUFFIX`, không hardcode secret).
   - Gắn `AWS::Lambda::Permission` giới hạn đúng `SourceAccount` và `SourceArn` của S3 bucket; cấu hình S3 Event Notification (`prefix: raw/trips/`, `suffix: .csv`).
   - Tạo CloudWatch Alarm `nyc-taxi-trigger-crawler-errors` (`Errors > 0`, chu kỳ `300s`) và CloudWatch Dashboard `datalake-nyc-taxi-dashboard` (nhúng bảng chi phí CSV vs Parquet `Q00a`–`Q00f`, biểu đồ Lambda `Invocations`/`Errors`/`Duration` và Athena `ProcessedBytes`).
2. **Kiểm thử luồng nạp tăng trưởng 2 ngày holdout (`scripts/upload_week3_incremental.sh`):** Upload `dt=2025-01-30` (`133,266` dòng) và `dt=2025-01-31` (`133,579` dòng) lên S3. S3 Event kích hoạt Lambda `2` lần (`Errors: 0`): lượt 1 (`533.57 ms`) gọi `StartCrawler` thành công; lượt 2 (`453.48 ms`) bắt `CrawlerRunningException` và bỏ qua an toàn. Glue Crawler tự quét thêm đúng 2 phân vùng mới → bảng `trips` đạt **`31` phân vùng**.
3. **Nạp tăng trưởng Parquet Snappy & Kiểm tra Data Quality (`sql/02_week3_incremental_and_dq.sql` & `sql/dqdl_trips_ruleset.dqdl`):**
   - `INSERT INTO trips_parquet_snappy WHERE dt IN ('2025-01-30', '2025-01-31')` quét `26.659 MiB`, đưa bảng lên chính xác **`3,475,204` dòng / `31` ngày** (khớp 100% `raw_csv`).
   - Chạy bộ `13` luật Glue Data Quality đạt **`DQ score 69%` (`9/13 PASS`, `4/13 FAIL`)**, đối chiếu khớp 100% với câu SQL `DQ_SUMMARY` trên Athena.

![Hình 3.7 – CloudFormation hiển thị đầy đủ 3 stack (datalake-foundation, datalake-glue, datalake-automation)](evidence/week3/cfn_automation_stack.png)

![Hình 3.8 – CloudWatch Logs Lambda xử lý sự kiện S3 và bắt an toàn CrawlerRunningException](evidence/week3/lambda_trigger_logs.png)

![Hình 3.9 – Athena xác nhận khớp 3,475,204 dòng / 31 ngày sau nạp tăng trưởng Tuần 3](evidence/week3/athena_incremental_check.png)

### 3.4. Tuần 4 (`26/12/2026 – 01/01/2027`): Kiểm thử tổng thể 31 ngày, Trực quan hóa, Demo & Cleanup

1. **Rà soát hạ tầng, sơ đồ kiến trúc, bảo mật & dọn dẹp (`Hào – 24110013`):** Khắc phục lỗi truyền tham số `rebuild_all.sh` trong `README.md`, cập nhật 4 nhãn trên `docs/architecture_diagram.drawio` và xuất lại PNG (`1537×908 px`), lập ma trận Least-Privilege Review cho `LabRole` (Mục 4.5), xuất Cost Explorer (`$0.77`) + Tag Audit (`resourcegroupstaggingapi`) trên CloudShell, và thực thi `scripts/cleanup_all.sh` (`29/12/2026`, xác nhận `DELETE`) xóa sạch toàn bộ 3 stack + S3 bucket + chuyển KMS CMK sang `Pending deletion`.
2. **Đồng bộ kiểm thử `31` ngày & Trực quan hóa (`Nguyên – 24110040`):** Phát hiện `trips_parquet_uncompressed` ở Tuần 3 vẫn ở `29` ngày trong khi `trips` và `trips_parquet_snappy` đã ở `31` ngày → tách riêng `sql/03a_week4_sync_uncompressed_31days.sql` để nạp nốt 2 ngày holdout 1 lần duy nhất, đối chiếu khớp `3,475,204` dòng / `31` ngày trên cả 3 lớp (`Q11`), đo dung lượng S3 `processed/` (`74.3 MB` SNAPPY / `99.1 MB` NONE), chạy bộ `17` truy vấn `sql/03_week4_e2e_31days.sql` qua `scripts/benchmark_athena_week2.py` và sinh 3 biểu đồ `300 DPI` bằng `scripts/generate_week4_charts.py`.
3. **Quay Video Demo Live (`Hào 04:58` + `Nguyên 04:26`):** Cả hai thành viên cùng thuyết minh trực tiếp trên AWS Console (`us-east-1`, Account `0567-4580-1691`) theo đúng phần việc trong worklog (Hào: kiến trúc & hạ tầng/CloudWatch/Cost; Nguyên: Athena `31` ngày, Parquet, Glue DQDL `69%`, 3 biểu đồ & chốt kết quả) và hoàn thiện video `Demo_P620_24110013_24110040.mp4` (`09:25 ≤ 10:00`).

---

## 4. Bảo mật & Đánh giá Quyền tối thiểu (Security & Least-Privilege Review)

### 4.1. Quản lý danh tính (IAM) và giới hạn Learner Lab

Theo quy định của AWS Academy Learner Lab, sinh viên không được phép tạo IAM User, Group hoặc Role mới. Toàn bộ dịch vụ trong hệ thống (Glue Crawler, Lambda Trigger, CloudFormation, Athena thực thi dưới phiên làm việc) đều sử dụng **`LabRole`** (`arn:aws:iam::056745801691:role/LabRole`). Để khắc phục việc `LabRole` mang quyền rộng ở tầng Identity-based Policy, nhóm thiết lập phòng thủ nhiều lớp bằng **Resource-based Policies** (KMS Key Policy, S3 Bucket Policy và Lambda Resource Policy).

### 4.2. An ninh mạng (Network & Security Groups)

Hệ thống sử dụng **100% dịch vụ Serverless** (Amazon S3, AWS KMS, AWS Lambda, AWS Glue, Amazon Athena, Amazon CloudWatch), không triển khai EC2, RDS hay VPC/NAT Gateway nên **Security Group = N/A** (không có cổng TCP/UDP công khai `0.0.0.0/0` nào được mở). Mọi kết nối truyền dữ liệu tới S3 đều bắt buộc đi qua giao thức HTTPS/TLS nhờ luật `DenyInsecureTransport` (`aws:SecureTransport = false`).

### 4.3. Mã hóa dữ liệu & Chính sách S3 Bucket

- **Mã hóa khi lưu trữ (Encryption at Rest):** Khóa KMS CMK `alias/datalake-s3-kms` được cấu hình làm mã hóa mặc định (`SSE-KMS`) cho S3 bucket kèm **`BucketKeyEnabled: true`**, và bắt buộc cho toàn bộ kết quả truy vấn Athena trong Workgroup `datalake-analytics-wg`.
- **Khóa truy cập công khai:** Bật đủ 4 tùy chọn `BlockPublicAcls`, `BlockPublicPolicy`, `IgnorePublicAcls`, `RestrictPublicBuckets` và bật `ObjectOwnership: BucketOwnerEnforced` (vô hiệu hóa hoàn toàn cơ chế ACL cũ).
- **3 luật Explicit Deny trong `DataLakeBucketPolicy` (`infrastructure/week1-foundation.yaml`):**
  1. `DenyUnencryptedObjectUploads`: Từ chối mọi `s3:PutObject` không gửi header `s3:x-amz-server-side-encryption = aws:kms`.
  2. `DenyWrongKmsKeyUploads`: Từ chối mọi `s3:PutObject` dùng khóa `aws/s3` mặc định hoặc sai ARN của khóa CMK `alias/datalake-s3-kms`.
  3. `DenyInsecureTransport`: Từ chối mọi thao tác `s3:*` qua HTTP không mã hóa (`aws:SecureTransport = false`).

### 4.4. Quản lý bí mật (Secrets & Credentials Hygiene)

- Không ghi cứng AWS Access Key, Secret Key, Session Token hay tên bucket nhạy cảm trong mã nguồn Python/YAML/Shell.
- Hàm Lambda nhận cấu hình qua biến môi trường (`CRAWLER_NAME`, `EXPECTED_PREFIX`, `EXPECTED_SUFFIX`).
- Tệp `.gitignore` chặn tuyệt đối `.aws/`, `*credentials*`, `*.pem`, `*.ppk`, `labsuser*`, `.env*`, `*.key`, `*.secret` và toàn bộ tệp dữ liệu lớn `data_local/`, `*.parquet`, `*.csv` (ngoại trừ `evidence/**/*.csv`).

### 4.5. Đánh giá Quyền tối thiểu cho Amazon Athena & AWS Glue (Documented Least-Privilege Review — Expected Product #4)

Nhằm đáp ứng yêu cầu **documented least-privilege review of the Athena/Glue permissions** của Đề tài `P620`, bảng dưới đây đối chiếu trực tiếp quyền thực tế của `LabRole` trên Learner Lab với **ma trận quyền tối thiểu chuẩn sản xuất (Production Least-Privilege Target)** và biện pháp kiểm soát bù trừ nhóm đã áp dụng:

| Thành phần | Quyền thực tế trên Learner Lab (`LabRole`) | Rủi ro nếu chạy Production | Bộ quyền tối thiểu đề xuất (Least-Privilege Target) | Biện pháp giảm thiểu đã áp dụng trong dự án |
| :--- | :--- | :--- | :--- | :--- |
| **AWS Glue Crawler** (`nyc-taxi-raw-crawler`) | Kế thừa quyền rộng trên S3, Glue, CloudWatch từ `LabRole` | Có thể đọc/ghi sang bucket hoặc database khác nếu cấu hình nhầm | • S3: chỉ `s3:GetObject`, `s3:ListBucket` trên `raw/trips/*` và `raw/zones/*` (Read-only)<br>• Glue: chỉ `glue:GetDatabase`, `glue:*Table*`, `glue:*Partition*` trên database `datalake_nyc_taxi_db`<br>• KMS: chỉ `kms:Decrypt`, `kms:DescribeKey` trên CMK `alias/datalake-s3-kms`<br>• Logs: `logs:CreateLogStream`, `logs:PutLogEvents` trên `/aws-glue/crawlers` | Giới hạn phạm vi quét bằng 2 `S3Targets` cố định, khóa `SchemaChangePolicy` ở chế độ `LOG` (không tự xóa/ghi đè bảng), và KMS Key Policy chỉ mở đúng 5 action mật mã cho `LabRole` |
| **Amazon Athena Analyst / ETL** (`datalake-analytics-wg`) | Dùng chung phiên `LabRole` có toàn quyền Athena/S3/Glue | Có thể chạy truy vấn không giới hạn dung lượng, tắt mã hóa kết quả hoặc ghi đè dữ liệu `raw/` | • Athena: chỉ `athena:StartQueryExecution`, `GetQueryExecution`, `GetQueryResults` giới hạn điều kiện `aws:ResourceTag/Project` trên Workgroup `datalake-analytics-wg`<br>• S3: Read-only trên `raw/*`; Read/Write chỉ trên `processed/*` và `athena-results/*`<br>• Glue: Read trên `raw` tables; Write metadata chỉ trên bảng `processed` trong `datalake_nyc_taxi_db`<br>• KMS: `kms:Decrypt`, `kms:Encrypt`, `kms:GenerateDataKey*` giới hạn điều kiện `kms:ViaService = s3.us-east-1.amazonaws.com` | Bật `EnforceWorkGroupConfiguration: true` buộc mọi truy vấn tuân thủ trần `1 GiB` và `SSE_KMS`; S3 Bucket Policy chặn mọi thao tác ghi sai khóa CMK hoặc qua HTTP |
| **AWS Lambda Trigger** (`nyc-taxi-trigger-crawler`) | Gán `LabRole` (rộng hơn mức cần thiết cho 1 hàm trigger) | Nếu mã nguồn bị khai thác có thể gọi các API AWS ngoài phạm vi Glue | • Glue: chỉ duy nhất `glue:StartCrawler` trên ARN `arn:aws:glue:us-east-1:056745801691:crawler/nyc-taxi-raw-crawler`<br>• Logs: chỉ `logs:CreateLogGroup`, `CreateLogStream`, `PutLogEvents` trên `/aws/lambda/nyc-taxi-trigger-crawler`<br>• Không cấp bất kỳ quyền `s3:GetObject` / `s3:PutObject` / `kms:*` nào vì Lambda chỉ đọc tên key từ payload sự kiện | `AWS::Lambda::Permission` ràng buộc chặt `Principal: s3.amazonaws.com`, `SourceAccount` và `SourceArn` của duy nhất bucket Data Lake; code lọc chặt `prefix=raw/trips/` & `suffix=.csv` |
| **AWS KMS CMK** (`alias/datalake-s3-kms`) | Key Policy tách biệt `root` (quản trị) và `LabRole` (mật mã) | Nếu gộp `kms:*` cho Role ứng dụng có thể tự xóa/vô hiệu hóa khóa | • Key Admin Role riêng cho `kms:Create*`, `ScheduleKeyDeletion`, `PutKeyPolicy`<br>• Service Roles chỉ có `Encrypt`, `Decrypt`, `ReEncrypt*`, `GenerateDataKey*`, `DescribeKey` kèm `Condition` theo `kms:ViaService` | Đã áp dụng tách rõ 2 Statement trong `week1-foundation.yaml`: chỉ `root` có `kms:*`, còn `LabRole` chỉ được cấp đúng 5 quyền mật mã tối thiểu |

**Kết luận đánh giá:** Do ràng buộc kỹ thuật của Learner Lab không cho phép tách 3 IAM Role riêng (`GlueCrawlerRole`, `LambdaTriggerRole`, `AthenaAnalystRole`), nhóm đã thực thi nguyên tắc đặc quyền tối thiểu tối đa ở tầng Resource-based Policy (KMS Key Policy, S3 Bucket Policy, Lambda Permission) và Workgroup Enforcement; đồng thời tài liệu hóa sẵn bộ chính sách tách vai trò để sẵn sàng áp dụng ngay khi triển khai lên tài khoản AWS Production.

---

## 5. Kiểm thử, Chất lượng dữ liệu & Giám sát (Testing, Data Quality & Monitoring)

### 5.1. Ma trận kịch bản kiểm thử tổng thể (End-to-End Test Matrix)

| Nhóm kiểm thử | Kịch bản kiểm tra | Kỳ vọng | Kết quả đo thực tế |
| :--- | :--- | :--- | :--- |
| **Bảo mật S3/KMS** | Chạy `verify_week1_security.sh`: (1) Upload không mã hóa, (2) Upload bằng `aws/s3`, (3) Upload đúng CMK ARN | (1) `AccessDenied`, (2) `AccessDenied`, (3) `200 OK` + `BucketKey: True` | **Đạt `3/3`** (`evidence/week1/security_probe.png`) |
| **Catalog & Crawler** | Quét tách riêng `raw/trips/` và `raw/zones/` ở Tuần 2 (`29` ngày) và tăng trưởng Tuần 3 (`+2` ngày) | Tạo đúng 2 bảng không gộp lỗi; tăng từ `29` lên `31` partitions | **Đạt** (`42 s` lần đầu; `31` partitions sau tăng trưởng) |
| **Event-Driven & Concurrency** | Upload đồng thời 2 ngày holdout (`2025-01-30`, `31`) kích hoạt Lambda | Lambda `Errors = 0`, bắt `CrawlerRunningException` trả `already_running` | **Đạt** (`Invocations: 2`, `Errors: 0`, `533.57 ms` & `453.48 ms`) |
| **Đối chiếu toàn vẹn 31 ngày** | So sánh `COUNT(*)` và `COUNT(DISTINCT dt)` giữa `raw_csv`, `parquet_uncompressed`, `parquet_snappy` | Cả 3 lớp khớp `3,475,204` dòng / `31` ngày | **Đạt 100%** (`Q11` execution `83f1a84d-b9be-4679-9bda-75249abb89d1`, `2.036 s`, `351.19 MB` scanned — `evidence/week4/athena_e2e_31days_reconcile.png`) |
| **Hiệu năng & Chi phí SQL** | Chạy đối chứng CSV vs Parquet NONE vs Parquet SNAPPY (Full scan & 1-day partition) + 10 câu phân tích | 100% `SUCCEEDED`; Parquet SNAPPY giảm `> 95%` dữ liệu quét | Tuần 2 (`29` ngày): **`16/16 SUCCEEDED`**, giảm `-96.46%` full scan & `-99.85%` 1 ngày; **Tuần 4 (`31` ngày): `17/17 SUCCEEDED`**, giảm `-96.47%` full scan (`12.398 MiB`) & `-99.87%` 1 ngày (`0.460 MiB`), tổng chi phí `$0.004612` (`evidence/week4/benchmark_results_31days.csv`) |
| **Chất lượng dữ liệu (DQ)** | Chạy `13` luật Glue DQDL & SQL `DQ_SUMMARY` đối chiếu | Phát hiện chính xác bản ghi lỗi nghiệp vụ, số liệu khớp 100% giữa Glue và Athena | **Đạt** (`DQ score 69%`, `9/13 PASS`, `4/13 FAIL` khớp tuyệt đối `DQ_SUMMARY`) |

### 5.2. Kết quả Benchmark CSV vs Parquet (Lưu trữ, Quét dữ liệu, Độ trễ & Chi phí)

#### a) Mốc đối chứng đã kiểm chứng trên AWS (`29` ngày – `3,208,359` dòng, nguồn `evidence/week2/benchmark_results.csv`)

| Truy vấn | Kịch bản | Scanned (`MiB`) | Billed (`MiB`, min `10`) | Giảm quét vs CSV full | Exec (`ms`) | Chi phí (`USD`) | Giảm chi phí |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan` | CSV Full Scan | `324.533` | `324.53` | `0.00%` | `1,675` | `$0.001547` | `0.00%` |
| `Q00b_parquet_uncomp_full_scan` | Parquet NONE Full Scan | `13.060` | `13.06` | `-95.98%` | `1,364` | `$0.000062` | `-95.99%` |
| `Q00c_parquet_snappy_full_scan` | Parquet SNAPPY Full Scan | `11.479` | `11.48` | `-96.46%` | `1,114` | `$0.000055` | `-96.44%` |
| `Q00d_csv_partition_1day` | CSV 1-Day Partition | `14.023` | `14.02` | `-95.68%` | `952` | `$0.000067` | `-95.67%` |
| `Q00e_parquet_uncomp_partition_1day` | Parquet NONE 1-Day Partition | `0.551` | `10.00` | `-99.83%` | `637` | `$0.000048` | `-96.90%` |
| `Q00f_parquet_snappy_partition_1day` | Parquet SNAPPY 1-Day Partition | `0.491` | `10.00` | `-99.85%` | `590` | `$0.000048` | `-96.90%` |

- **Lưu trữ S3 (`29` ngày):** CSV `324.53 MiB` → Parquet `NONE` `92.40 MiB` (`-71.53%`) → Parquet `SNAPPY` `69.13 MiB` (`-78.70%`).
- **Tổng chi phí 16 câu SQL Tuần 2:** **`$0.002735`** (đơn giá Athena `$5.00/TB`, tối thiểu `10 MB/query`).

#### b) Kết quả kiểm thử tổng thể `31` ngày (`3,475,204` dòng – Tuần 4)

- **Đối chiếu toàn vẹn 3 lớp (`Q11`, execution `83f1a84d-b9be-4679-9bda-75249abb89d1`, `Athena v3`, `2.036 s`, `351.19 MB` scanned):** Cả `raw_csv`, `parquet_uncompressed` và `parquet_snappy` đều khớp tuyệt đối **`3,475,204` dòng / `31` ngày** (`0` dòng mất hoặc trùng lặp).
- **So sánh dung lượng lưu trữ S3 cho đủ `31` ngày (`evidence/week4/s3_processed_31days_sizes.png`):**

| Lớp lưu trữ (`31` ngày – `01/2025`) | Thư mục S3 | Số dòng | Số file | Dung lượng thực đo | Giảm so với CSV |
| :--- | :--- | :---: | :---: | :---: | :---: |
| Raw CSV (`trips`) | `raw/trips/` | `3,475,204` | `31` | `351.46 MiB` *(+ `0.01 MiB` zones)* | `0.00%` (Mốc gốc) |
| Parquet không nén (`NONE`) | `processed/parquet_uncompressed/` | `3,475,204` | `60` | **`99.1 MB`** | **`-71.80%`** |
| Parquet nén (`SNAPPY`) | `processed/parquet_snappy/` | `3,475,204` | `60` | **`74.3 MB`** | **`-78.86%`** |

![Hình 5.0a – Đối chiếu 3 lớp lưu trữ khớp 3,475,204 dòng / 31 ngày trên Athena (Q11)](evidence/week4/athena_e2e_31days_reconcile.png)

![Hình 5.0b – Dung lượng S3 lớp processed/ cho 31 ngày: parquet_snappy (74.3 MB) và parquet_uncompressed (99.1 MB)](evidence/week4/s3_processed_31days_sizes.png)

- **Bảng đối chứng `6` truy vấn `Q00a`–`Q00f` trên đủ `31` ngày (`3,475,204` dòng, nguồn `evidence/week4/benchmark_results_31days.csv`, `17/17 SUCCEEDED`):**

| Truy vấn | Kịch bản | Scanned (`MiB`) | Billed (`MiB`, min `10`) | Giảm quét vs CSV full | Exec (`ms`) | Chi phí (`USD`) | Giảm chi phí |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan_31d` | CSV Full Scan | `351.192` | `351.19` | `0.00%` | `1,548` | `$0.001675` | `0.00%` |
| `Q00b_parquet_uncomp_full_scan_31d` | Parquet NONE Full Scan | `14.055` | `14.05` | `-96.00%` | `1,253` | `$0.000067` | `-96.00%` |
| `Q00c_parquet_snappy_full_scan_31d` | Parquet SNAPPY Full Scan | `12.398` | `12.40` | `-96.47%` | `1,259` | `$0.000059` | `-96.48%` |
| `Q00d_csv_partition_1day_31d` | CSV 1-Day Partition | `13.307` | `13.31` | `-96.21%` | `1,009` | `$0.000063` | `-96.24%` |
| `Q00e_parquet_uncomp_partition_1day_31d` | Parquet NONE 1-Day Partition | `0.498` | `10.00` | `-99.86%` | `656` | `$0.000048` | `-97.13%` |
| `Q00f_parquet_snappy_partition_1day_31d` | Parquet SNAPPY 1-Day Partition | `0.460` | `10.00` | `-99.87%` | `518` | `$0.000048` | `-97.13%` |

- **Tổng chi phí `17` truy vấn kiểm thử tổng thể `31` ngày (`Q00a`–`Q00f`, `Q01`–`Q11`):** **`$0.004612`** (`17/17 SUCCEEDED`).

![Hình 5.1 – Biểu đồ so sánh dung lượng lưu trữ S3 và Data Scanned trên Athena (CSV vs Parquet)](evidence/week4/chart_01_storage_and_scan_comparison.png)

![Hình 5.2 – Biểu đồ thời gian thực thi Engine Athena và hiệu ứng sàn tính phí 10 MB/query](evidence/week4/chart_02_cost_and_latency_comparison.png)

**Nhận xét kỹ thuật:**
- Chuyển từ định dạng hàng (`CSV`) sang định dạng cột (`Parquet SNAPPY`) cho phép Athena chỉ đọc đúng `2–3` cột xuất hiện trong mệnh đề `SELECT`/`WHERE` (Column Projection), giảm lượng dữ liệu quét trên toàn bảng hơn **`96%`** và giảm thời gian thực thi từ `1,675 ms` xuống `1,114 ms` (`-33.5%`).
- Khi kết hợp **Partition Pruning** theo ngày (`WHERE dt = '...'`), dữ liệu quét thực tế chỉ còn `~0.49 MiB` (`590 ms`, giảm `99.85%`). Tuy nhiên do chính sách tính phí tối thiểu **`10 MB/query`** của Amazon Athena, mức `Billed` dừng ở sàn `10.00 MiB` (`$0.000048`/câu). Phát hiện này cho thấy ở quy mô dữ liệu nhỏ (`< 5 GB`), không nên phân vùng quá mịn (ví dụ theo giờ `dt + hour`) vì sẽ làm tăng số file nhỏ và chi phí đọc metadata mà không giảm thêm tiền tính trên sàn `10 MB`.

### 5.3. Phân tích nghiệp vụ NYC Taxi (10 câu SQL `Q01`–`Q10` & Xu hướng 31 ngày)

- **Phân bố doanh thu theo quận (`Q05`):** `Manhattan` dẫn đầu với `75.05%` doanh thu, theo sau là `Queens` (`22.00%`, chủ yếu nhờ 2 sân bay `JFK` và `LaGuardia`) và `Brooklyn` (`1.99%`).
- **Điểm nóng đón khách & tuyến đường (`Q03`, `Q04`, `Q09`):** `Midtown Center` đứng đầu số lượt đón khách (`156,310` chuyến trong 29 ngày), trong khi `JFK Airport` dẫn đầu doanh thu (`$9.95M`); tuyến nội bộ đông nhất là `Upper East Side South → Upper East Side North`.
- **Hành vi thanh toán & tiền tip (`Q07`):** Thanh toán bằng thẻ tín dụng (`Credit card`) chiếm áp đảo với tỷ lệ tip trung bình `26.8%` (`$4.11`/chuyến), trong khi giao dịch tiền mặt (`Cash`) không ghi nhận tiền tip trên đồng hồ (`0.0%`).
- **Xu hướng 31 ngày (`Q01`, `Q06`, `Q08`, `Q10`):** Tổng toàn tháng `01/2025` đạt chính xác **`3,475,204` chuyến** với tổng doanh thu **`$89.00M`**. Đáng chú ý, biểu đồ thời gian làm nổi bật 3 ngày có tỷ lệ bản ghi bất thường tăng vọt (`20/01`: `6.72%`, `30/01`: `7.37%`, `31/01`: `9.23%`), trực tiếp dẫn sang phát hiện ở khâu Data Quality.

![Hình 5.3 – Xu hướng số chuyến và doanh thu 31 ngày NYC Yellow Taxi tháng 01/2025 (kèm 2 ngày holdout và mốc DQ spike)](evidence/week4/chart_03_daily_trips_revenue_31days.png)

### 5.4. Kết quả kiểm tra chất lượng dữ liệu (AWS Glue Data Quality & SQL Audit)

Bộ `13` luật DQDL (`sql/dqdl_trips_ruleset.dqdl`) chạy trên toàn bộ **`3,475,204` dòng / `31` ngày** của bảng `trips_parquet_snappy` (run ID `dqrun-74390d0d18462012013ffadfe89ff836f8421616`) đạt **`DQ score = 69%` (`9/13 PASS`, `4/13 FAIL`)**, đối chiếu khớp hoàn toàn với câu SQL `DQ_SUMMARY` trên Athena (`64.412 MiB` scanned):

| Nhóm luật / Chỉ tiêu | Quy tắc kiểm tra | Kết quả đo thực tế | Đánh giá & Nguyên nhân |
| :--- | :--- | :--- | :---: |
| **Toàn vẹn cấu trúc (7 luật)** | `RowCount = 3475204`, `ColumnCount = 21`, `IsComplete` 5 cột khóa (`dt`, `pickup/dropoff`, `pu/do location`) | `0` giá trị NULL trên các cột bắt buộc; đủ `3,475,204` dòng & `21` cột | **PASS (`7/7`)** |
| **Miền giá trị & Quãng đường (2 luật)** | `vendorid in [1,2,6,7]`; `trip_distance >= 0` (`threshold >= 0.99`) | `vendorid` hợp lệ 100%; `trip_distance <= 0` gồm `90,893` dòng (chủ yếu `= 0`, không âm) | **PASS (`2/2`)** |
| **Rule 10 – Giá cước âm** | `fare_amount >= 0 with threshold >= 0.95` | `144,118` dòng `< 0` (`4.15%`, giá trị nhỏ nhất `-900.0`) | **FAIL** (lỗi thật từ giao dịch hoàn/hủy cước trong dữ liệu gốc TLC) |
| **Rule 11 – Tổng tiền âm** | `total_amount >= 0 with threshold >= 0.95` | `63,037` dòng `< 0` (`1.81%`, giá trị nhỏ nhất `-901.0`) | **FAIL** (lỗi thật do bản ghi hoàn tiền / tranh chấp cước) |
| **Rule 12 – Số hành khách** | `passenger_count > 0 with threshold >= 0.80` | `24,656` dòng `<= 0` cùng một tỷ lệ lớn giá trị `NULL` (nhà cung cấp không ghi nhận) | **FAIL** (đặc thù thiếu dữ liệu `passenger_count` ở dữ liệu gốc TLC) |
| **Rule 13 – Logic thời gian** | `CustomSql: tpep_dropoff_datetime < tpep_pickup_datetime <= 100` | Thực tế phát hiện **`124` dòng** (`> 100`) | **FAIL** (lỗi lệch đồng hồ thiết bị trên xe) |

Nhóm chủ động **giữ nguyên kết quả trung thực (`69%`)** thay vì hạ ngưỡng để ép đạt `100%`, vì mục tiêu của Data Quality trong Data Lake là cảnh báo chính xác sai lệch dữ liệu gốc trước khi đẩy sang tầng phân tích/BI hoặc tạo tầng `curated/` đã làm sạch.

![Hình 5.4 – Kết quả đánh giá AWS Glue Data Quality (DQ score 69%, 9/13 PASS, 4/13 FAIL)](evidence/week3/glue_dqdl_results.png)

![Hình 5.5 – Truy vấn SQL DQ_SUMMARY trên Athena đối chiếu khớp 100% số lượng bản ghi vi phạm](evidence/week3/athena_dq_checks.png)

### 5.5. Giám sát vận hành trên Amazon CloudWatch

- **CloudWatch Logs:** Nhóm log `/aws/lambda/nyc-taxi-trigger-crawler` ghi nhận đầy đủ 2 lượt gọi thực tế khi nạp 2 ngày holdout (`Duration: 533.57 ms` & `453.48 ms`, `Max Memory Used: 90 MB / 128 MB`, `Errors: 0`).
- **CloudWatch Alarm:** Cảnh báo `nyc-taxi-trigger-crawler-errors` (`Errors > 0`) duy trì trạng thái **`OK`** xuyên suốt quá trình vận hành.
- **CloudWatch Dashboard:** Bảng điều khiển `datalake-nyc-taxi-dashboard` (khung `1w`) hợp nhất bảng chi phí CSV vs Parquet (`Q00a`–`Q00f`), đồ thị Lambda (`Invocations`, `Errors`, `Duration`) và metric Athena `ProcessedBytes` trên cùng một màn hình quan sát.

![Hình 5.6 – CloudWatch Dashboard datalake-nyc-taxi-dashboard (khung 1 tuần)](evidence/week3/cloudwatch_dashboard.png)

---

## 6. Quản lý Chi phí, Tối ưu hóa & Dọn dẹp tài nguyên (Cost Management & Cleanup)

### 6.1. Báo cáo chi phí thực tế từ AWS Cost Explorer

Tính đến ngày **`28/12/2026`** (`01/12/2026 – 28/12/2026`, sau khi hoàn tất toàn bộ triển khai, kiểm thử tổng `31` ngày và quay Video Demo live), tổng chi phí tích lũy toàn dự án chỉ ở mức **`$0.77` / `$50.00`** ngân sách Learner Lab (**`1.54%`** hạn mức):

| Dịch vụ AWS | Chi phí tích lũy đến Tuần 3 (`23/12`) | Chi phí thực tế Tuần 4 (`28/12`) | Ghi chú phát sinh |
| :--- | :---: | :---: | :--- |
| **AWS KMS** | `$0.41` | **`$0.56`** | Phí cố định `$1.00/tháng` cho 1 CMK (`~$0.033/ngày`); gọi API gần như `$0` nhờ `S3 Bucket Key` |
| **AWS Glue** | `$0.15` | **`$0.15`** | Glue Crawler (`0.121` DPU-hours lần đầu + 1 lần tăng trưởng) và 1 phiên đánh giá Glue DQDL |
| **Amazon CloudWatch** | `$0.01` | **`$0.02`** | Dashboard `datalake-nyc-taxi-dashboard`, Alarm và Logs Lambda |
| **Amazon Athena** | `$0.02` | **`$0.02`** | Toàn bộ DDL, `INSERT INTO` chuyển Parquet (`NONE`/`SNAPPY`) và các lượt benchmark `29` + `31` ngày (`$5.00/TB`) |
| **Amazon S3** | `$0.01` | **`$0.01`** | Lưu trữ `< 600 MiB` (`raw/` `351.46 MiB` + `processed/` `173.4 MB` + `athena-results/`) |
| **AWS Lambda / CloudFormation / CloudShell / SNS / Tax** | `$0.00` | **`$0.00`** | Nằm hoàn toàn trong mức miễn phí / siêu nhỏ |
| **Tổng cộng** | **`$0.60`** | **`$0.77`** | **Chỉ chiếm `1.54%` ngân sách `$50.00` của Learner Lab** |

> **Ghi chú về Tagging & Cost Allocation Tags trên Learner Lab:** Do tài khoản AWS Academy Learner Lab là tài khoản member trong AWS Organization nên quyền kích hoạt User-defined Cost Allocation Tags trên Cost Explorer và quyền `resource-explorer-2:Search` bị giới hạn bởi SCP của Lab. Nhóm đã kiểm chứng trực tiếp qua AWS CloudShell (`aws resourcegroupstaggingapi get-resources --region us-east-1 --tag-filters Key=Project,Values=DataLake-S3-Glue-Athena`) xác nhận toàn bộ các tài nguyên chính (`datalake-foundation`, `datalake-glue`, `datalake-automation`, `datalake-nyc-taxi-dashboard`) đều mang đầy đủ 2 tag `Project = DataLake-S3-Glue-Athena` và `Owner = 24110013-24110040` (Hình 6.3).

![Hình 6.1 – AWS Cost Explorer giai đoạn Tuần 3 (tổng tích lũy $0.60 / $50.00)](evidence/week3/cost_explorer_week3.png)

![Hình 6.2 – AWS Cost Explorer Tuần 4 (01/12–28/12/2026) phân theo Dịch vụ — Tổng $0.77 / $50.00](evidence/week4/cost_explorer_by_service.png)

![Hình 6.3 – Kiểm chứng gắn đủ tag Project và Owner qua CloudShell resourcegroupstaggingapi](evidence/week4/cost_explorer_by_tag.png)

### 6.2. Tổng hợp 5 kỹ thuật tối ưu hóa chi phí đã áp dụng

1. **Chuyển đổi định dạng cột & nén (`Parquet SNAPPY`):** Giảm **`78.70%`** dung lượng S3 trên `29` ngày (`324.53 → 69.13 MiB`) và **`78.86%`** trên đủ `31` ngày (`351.46 MiB → 74.3 MB`), đồng thời giảm `96.46%` lượng quét Athena full scan trên `29` ngày (`324.53 → 11.48 MiB`) và **`96.47%`** trên `31` ngày (`351.19 → 12.40 MiB`).
2. **Phân vùng theo ngày (`dt=YYYY-MM-DD`) kết hợp Partition Pruning:** Rút gọn lượng dữ liệu quét truy vấn 1 ngày xuống `0.491 MiB` (`-99.85%`, Tuần 2) và **`0.460 MiB` (`-99.87%`, `518 ms`, Tuần 4)**, tránh quét thừa các ngày không liên quan, đồng thời giữ hạt phân vùng theo ngày để phù hợp với sàn tính phí `10 MB/query` của Athena.
3. **Bật `S3 Bucket Key` cho `SSE-KMS`:** Giảm tới ~`99%` số lượng yêu cầu `kms:GenerateDataKey` / `kms:Decrypt` khi đọc/ghi hàng trăm tệp Parquet, giữ chi phí KMS chỉ ở mức phí thuê khóa cơ bản.
4. **S3 Lifecycle & Athena Scan Cutoff:** Tự động hủy phiên multipart upload treo sau `1` ngày, tự xóa kết quả tạm `athena-results/` sau `14` ngày, và khóa cứng `BytesScannedCutoffPerQuery = 1 GiB` (`~$0.005`/query tối đa) trên Workgroup.
5. **Crawler tăng trưởng (`CRAWL_NEW_FOLDERS_ONLY`) & Kiến trúc Serverless:** Chỉ quét thư mục phân vùng mới thay vì quét lại toàn bộ bucket; không phát sinh phí nhàn rỗi của EC2, EMR hay NAT Gateway.

### 6.3. Quy trình và minh chứng Dọn dẹp tài nguyên (Cleanup — thực hiện `29/12/2026`)

Để đảm bảo không phát sinh thêm chi phí sau khi kết thúc dự án (đặc biệt là phí KMS CMK `$1.00/tháng` và phí lưu trữ S3), ngày **`29/12/2026`** (sau khi hoàn tất quay Video Demo và chụp Cost Explorer), nhóm đã đồng bộ nhánh `hao` trên AWS CloudShell (`evidence/week4/cleanup_cloudshell_git_sync.png`) và chạy `bash scripts/cleanup_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1` (`evidence/week4/cleanup_cloudshell_run.png`) xóa sạch tài nguyên theo đúng 4 bước phụ thuộc:

1. Xóa stack `datalake-automation` (Lambda, Permission, Alarm, Dashboard).
2. Xóa stack `datalake-glue` (Glue Crawler & Glue Database).
3. Xóa sạch toàn bộ object trong S3 bucket (`aws s3 rm s3://datalake-nyc-taxi-24110013-us-east-1 --recursive`) để tránh lỗi `DELETE_FAILED`.
4. Xóa stack `datalake-foundation` (S3 Bucket, Athena Workgroup, đưa khóa KMS CMK `b153dc04-e8c3-47af-a7f3-4e533124da04` sang trạng thái **`PendingDeletion`**, `DeletionDate: 2027-01-05` — ngừng tính phí ngay lập tức) rồi bấm **End Lab**.

![Hình 6.4 – CloudShell đồng bộ nhánh hao kéo scripts/cleanup_all.sh trước khi chạy dọn dẹp (29/12/2026)](evidence/week4/cleanup_cloudshell_git_sync.png)

![Hình 6.5 – CloudShell xác nhận DELETE và thực thi scripts/cleanup_all.sh xóa 3 stack + toàn bộ object S3](evidence/week4/cleanup_cloudshell_run.png)

![Hình 6.6 – S3 Console xác nhận 0 bucket sau khi chạy scripts/cleanup_all.sh (29/12/2026)](evidence/week4/cleanup_s3_empty.png)

![Hình 6.7 – CloudFormation Console xác nhận 0 stack dự án đang hoạt động (chỉ còn stack mặc định Lab)](evidence/week4/cleanup_stacks_deleted.png)

![Hình 6.8 – KMS Console xác nhận khóa b153dc04-... ở trạng thái Pending deletion](evidence/week4/cleanup_kms_pending.png)

![Hình 6.9 – AWS CloudShell đối chứng đồng thời ListStacks, S3 trống và KMS DescribeKey PendingDeletion](evidence/week4/cleanup_cloudshell_verify.png)

---

## 7. Sự cố thực tế & Bài học kinh nghiệm (Problems Met & Lessons Learned)

| Tuần | Sự cố gặp phải thực tế | Nguyên nhân gốc rễ | Cách khắc phục & Bài học rút ra |
| :---: | :--- | :--- | :--- |
| 1 | Ô AWS KMS trên `draw.io` hiển thị khung đỏ rỗng khi xuất PNG | Dùng sai mã biểu tượng (`kms` thay vì `key_management_service`) và thiếu `strokeColor=#ffffff` | Đổi mã sang `mxgraph.aws4.key_management_service` và kiểm tra trực quan file PNG sau khi xuất |
| 1 | `git push` trả lỗi `403` trên máy cá nhân | Windows Credential Manager lưu tài khoản GitHub cũ | Xóa credential cũ, cấu hình đúng tài khoản nhánh `hao` và `nguyen` riêng biệt |
| 1 | Upload bằng khóa mặc định `aws/s3` ban đầu vẫn đi qua rule chỉ kiểm tra `aws:kms` | Thiếu điều kiện ràng buộc đúng ARN khóa CMK tự tạo | Bổ sung Statement thứ 2 `DenyWrongKmsKeyUploads` vào S3 Bucket Policy và kiểm chứng `3/3` bằng `verify_week1_security.sh` |
| 1 | Tệp CSV xuất ra có `22` dòng lệch tháng và cột số nguyên có `NULL` bị đổi thành `1.0` | Dữ liệu gốc TLC có bản ghi ngoài tháng `01/2025`; pandas mặc định ép cột int chứa `NaN` sang `float64` | Lọc chặt khoảng thời gian `2025-01`, ép kiểu `Int64` nullable và thay dấu phẩy trong `taxi_zone_lookup.csv` |
| 2 | Stack `datalake-glue` rollback ở lần deploy đầu | Khi bật `CRAWL_NEW_FOLDERS_ONLY`, AWS Glue bắt buộc cả `UpdateBehavior` và `DeleteBehavior` phải đặt `LOG` | Sửa `week2-glue.yaml` sang `LOG` cho cả hai thuộc tính; sửa cú pháp `Tags` dạng key-value map của `AWS::Glue::Crawler` |
| 2 | Athena chặn lệnh `CTAS` có `external_location` trỏ về `processed/` | Workgroup bật `EnforceWorkGroupConfiguration: true` để khóa giới hạn `1 GiB` & `SSE-KMS` | Chuyển sang `CREATE EXTERNAL TABLE ... LOCATION 's3://.../processed/...'` kết hợp `INSERT INTO` — giữ nguyên lớp bảo mật và tránh rơi dữ liệu vào `athena-results/` (bị xóa sau 14 ngày) |
| 2 | Ghi `'parquet.compression'='UNCOMPRESSED'` tạo ra tệp nhỏ bất thường (`56.36 MiB`) | Athena Engine v3 tự fallback giá trị `'UNCOMPRESSED'` về nén `GZIP` | Kiểm tra metadata tệp Parquet bằng `pyarrow`, đổi thuộc tính sang `'parquet.compression'='NONE'` → thu được đúng Parquet không nén (`92.40 MiB`) |
| 3 | Upload 2 ngày holdout cùng lúc có nguy cơ làm Lambda lỗi khi Crawler đang chạy | Glue Crawler chỉ cho phép chạy 1 phiên tại một thời điểm (`CrawlerRunningException`) | Bắt riêng `ClientError` mã `CrawlerRunningException` trong `lambda_trigger_crawler.py`, log `INFO` và trả `already_running` → giữ `Errors = 0`, CloudWatch Alarm luôn `OK` |
| 3 | `4/13` luật Glue Data Quality báo `FAIL` (`DQ score 69%`) | Dữ liệu gốc NYC Taxi chứa giao dịch hoàn cước âm (`-900`), thiếu `passenger_count` và `124` dòng `dropoff < pickup` | Đối chiếu khớp 100% với SQL `DQ_SUMMARY` trên Athena và giữ nguyên kết quả trung thực thay vì sửa ngưỡng ép đạt |
| 4 | Lệnh `bash scripts/rebuild_all.sh us-east-1` trong `README.md` truyền sai tham số; bảng `parquet_uncompressed` thiếu 2 ngày holdout | `$1` của `rebuild_all.sh` là `BUCKET_NAME` chứ không phải `REGION`; Tuần 3 chỉ nạp tăng trưởng cho bảng `snappy` | Sửa `README.md` truyền đủ tên bucket + region; tách riêng `sql/03a_week4_sync_uncompressed_31days.sql` để đồng bộ đủ 31 ngày trên cả 3 lớp trước khi chạy benchmark tổng thể |
| 4 | Cost Explorer trên Learner Lab chặn kích hoạt Cost Allocation Tags và Resource Explorer báo `AccessDenied`; video demo quay thô dài `28:22` | Tài khoản Learner Lab là member account bị giới hạn bởi SCP; video thô có nhiều đoạn chờ tải trang/chuyển tab | Đối chiếu trực tiếp tag `Project`/`Owner` bằng `aws resourcegroupstaggingapi get-resources` trên CloudShell (`cost_explorer_by_tag.png`); dùng `ffmpeg` cắt sạch khoảng lặng/tạp âm, cân âm lượng `-16 LUFS` và tăng `1.25x` còn `09:25` (`39.98 MiB`) |

---

## 8. Đóng góp của nhóm & Bản khai báo Sử dụng AI (Team Contribution & AI Usage Declaration)

### 8.1. Bảng phân công và tổng hợp số giờ đóng góp (4 tuần)

| Thành viên | Trách nhiệm chính xuyên suốt 4 tuần | Tuần 1 | Tuần 2 | Tuần 3 | Tuần 4 | Tổng 4 tuần | Chữ ký |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Trịnh Văn Phú Hào**<br>MSSV: `24110013` | Thiết kế sơ đồ kiến trúc, CloudFormation IaC (3 stack), KMS CMK & S3 Bucket Policy, kiểm thử bảo mật, upload dữ liệu SSE-KMS, S3 Event + Lambda + Glue Crawler, CloudWatch Dashboard/Alarm, Least-Privilege Review, demo hạ tầng, Cost Explorer & Cleanup tài nguyên | `8.5h` | `8.5h` | `8.5h` | **`8.5h`** | **`34.0h`** | *Trịnh Văn Phú Hào* |
| **Lê Đàm Nguyên**<br>MSSV: `24110040` (Nhóm trưởng) | Tiền xử lý dữ liệu NYC Taxi theo ngày, chuyển đổi Parquet (`DDL + INSERT INTO`), viết `16–17` câu SQL phân tích & script benchmark Athena, thiết kế `13` luật Glue DQDL & SQL kiểm lỗi, vẽ biểu đồ Python (`matplotlib`), demo phân tích, biên soạn báo cáo tuần/cuối kỳ & đóng gói nộp `P620_24110013_24110040` | `8.0h` | `8.5h` | `8.5h` | **`8.5h`** | **`33.5h`** | *Lê Đàm Nguyên* |
| **Tổng cộng nhóm** | *(Yêu cầu tối thiểu: ≥ `8.0h`/SV/tuần · ≥ `32.0h`/SV · ≥ `64.0h`/nhóm)* | **`16.5h`** | **`17.0h`** | **`17.0h`** | **`17.0h`** | **`67.5h`** | |

### 8.2. Bản khai báo Sử dụng AI (Phụ lục B – Tổng hợp 4 tuần, đủ 3 vế)

| Tuần / Hạng mục | Công cụ | Vế 1: Nội dung đã hỏi (`PROMPT`) | Vế 2: Kết quả tạo ra (`AI TẠO RA`) | Vế 3: Cách kiểm tra và chỉnh sửa (`SV ĐÃ SỬA`) |
| :--- | :--- | :--- | :--- | :--- |
| **Tuần 1** – Sơ đồ kiến trúc, `week1-foundation.yaml`, `verify_week1_security.sh`, `prepare_nyc_taxi_data.py` | Gemini 4 Neon | Nhờ gợi ý luồng S3–Lambda–Glue–Athena (draw.io), mẫu CloudFormation tạo KMS CMK dùng `LabRole`, S3 Bucket Policy chặn upload không mã hóa, Athena Workgroup `1 GiB` và script Python tách file Parquet NYC Taxi ra CSV theo ngày. | Khung file `.drawio`, template `week1-foundation.yaml`, script kiểm thử bảo mật và script tách dữ liệu ban đầu. | Sửa mã icon KMS (`key_management_service`) trên draw.io; bổ sung rule `DenyWrongKmsKeyUploads` chặn khóa `aws/s3`; lọc `22` dòng lệch tháng, ép kiểu `Int64` nullable và xử lý dấu phẩy file `zones`; deploy thật trên `us-east-1` và chạy pass `3/3` bài test bảo mật. |
| **Tuần 2** – `week2-glue.yaml`, `upload_week2_raw.sh`, `00_ctas_parquet.sql`, `01_analytics_queries.sql`, `benchmark_athena_week2.py` | Gemini 4 Neon | Nhờ viết mẫu CloudFormation Glue Database & Crawler (`LabRole`, `CRAWL_NEW_FOLDERS_ONLY`), script upload kèm KMS, bộ SQL chuyển đổi Parquet (`NONE`/`SNAPPY`), `16` truy vấn phân tích và script `boto3` đo `Data scanned`/`Billed`. | Template `week2-glue.yaml`, script upload/benchmark và bộ câu SQL `CTAS` + phân tích ban đầu. | Tự phát hiện lỗi rollback và sửa `UpdateBehavior: LOG`, sửa cú pháp `Tags` Glue Crawler; đổi `CTAS` sang `CREATE EXTERNAL TABLE + INSERT INTO` do Workgroup enforce; kiểm tra codec bằng `pyarrow` và sửa `'UNCOMPRESSED'` thành `'NONE'`; chạy thật pass `16/16` câu trên AWS (`3,208,359` dòng). |
| **Tuần 3** – `week3-automation.yaml`, `lambda_trigger_crawler.py`, `02_week3_incremental_and_dq.sql`, `dqdl_trips_ruleset.dqdl`, `generate_cost_comparison_md.py` | Gemini 4 Neon | Nhờ viết template CloudFormation Lambda trigger Glue Crawler, CloudWatch Alarm & Dashboard chứa bảng chi phí CSV vs Parquet, SQL nạp tăng trưởng 2 ngày holdout và bộ `13` luật DQDL. | Template `week3-automation.yaml`, mã Lambda, script `rebuild_all.sh`, câu SQL tăng trưởng, bộ luật DQDL và khung báo cáo Tuần 3. | Sửa đường dẫn mặc định `incremental_staging`; deploy thật và xác nhận Lambda bắt `CrawlerRunningException` (`Errors: 0`); kiểm chứng `INSERT INTO` khớp `3,475,204` dòng / `31` ngày; chạy DQDL đạt `69%` và quyết định giữ nguyên kết quả lỗi thật thay vì sửa ngưỡng; kiểm chứng lại tổng chi phí `$0.002735` và đối chiếu Cost Explorer `$0.60`. |
| **Tuần 4 (Hào – `24110013`)** – `cleanup_all.sh`, `architecture_diagram`, Least-Privilege Review, Video `ffmpeg`, Tag Audit & Cleanup AWS | Gemini 4 Neon | Nhờ rà soát repo theo yêu cầu `P620`, chỉnh nhãn sơ đồ kiến trúc, lập ma trận Least-Privilege Review cho `LabRole`, viết `cleanup_all.sh`, kịch bản demo hạ tầng, lệnh `ffmpeg` ghép video `≤ 10` phút và lệnh kiểm tra tag/KMS `PendingDeletion` trên CloudShell. | Script `cleanup_all.sh`, bảng Least-Privilege Review, gợi ý sửa tham số `rebuild_all.sh` và `4` nhãn `draw.io`, kịch bản hạ tầng, lệnh `ffmpeg` (`1.25x`, `-16 LUFS`) và lệnh đối chứng tag/cleanup. | Ép chuẩn `LF` cho `cleanup_all.sh`, đối chiếu bảng quyền tối thiểu với YAML thật, tự xuất PNG từ `draw.io` (`6b953bc`), quay live phần hạ tầng (`04:58`), phối hợp kiểm tra video đầu ra (`09:25`, `39.98 MiB`), chụp Cost Explorer (`$0.77`) & Tag Audit, chạy `cleanup_all.sh` (`29/12`) xóa sạch 3 stack + S3 + KMS `Pending deletion`, chụp đủ 6 ảnh cleanup và bấm **End Lab**. |
| **Tuần 4 (Nguyên – `24110040`)** – `03a/03_week4_*.sql`, `generate_week4_charts.py`, Demo phân tích, `FINAL_REPORT.docx`/`.pdf` & Đóng gói | Gemini 4 Neon | Nhờ tạo bộ SQL kiểm thử `31` ngày tương thích `benchmark_athena_week2.py`, script vẽ 3 biểu đồ `matplotlib`, kịch bản demo phần dữ liệu/DQDL, khung `REPORT_WEEK4.md` / `FINAL_REPORT.md` 9 mục và script xuất `FINAL_REPORT.docx`/`.pdf` chuẩn `15–30` trang. | File `03a_week4_sync_uncompressed_31days.sql`, `03_week4_e2e_31days.sql` (`17` câu), `generate_week4_charts.py`, kịch bản demo `04:26`, khung báo cáo và script xuất DOCX/PDF. | Kiểm chứng parser đọc đủ `17/17` truy vấn, sửa lỗi chồng nhãn `01-30`/`01-31` và tăng chi phí lên 6 chữ số thập phân (`453d383`), chạy live `Q11` (`3,475,204` dòng / `31` ngày), S3 `processed/` (`74.3 MB` / `99.1 MB`) & benchmark `17/17` câu (`$0.004612`, `28/12`), xuất 3 biểu đồ `300 DPI`, quay demo phân tích, tích hợp 6 ảnh cleanup, xuất & kiểm chứng `FINAL_REPORT.docx`/`.pdf` (`15–30` trang) và đóng gói `P620_24110013_24110040`. |

**Cam đoan:** Chúng tôi xin cam đoan toàn bộ dự án này là sản phẩm do chính chúng tôi triển khai và kiểm chứng trên tài khoản AWS Academy Learner Lab của nhóm (`0567-4580-1691`). Mọi sự hỗ trợ từ công cụ AI và nguồn tài liệu tham khảo đều được khai báo đầy đủ, minh bạch ở trên; cả hai thành viên đều hiểu và có thể giải thích mọi dòng mã, cấu hình cũng như số liệu trong báo cáo.

---

## 9. Tài liệu tham khảo (References)

1. Amazon Web Services, *Amazon S3 User Guide – Protecting data with server-side encryption (SSE-KMS) & S3 Bucket Keys*, https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html
2. Amazon Web Services, *AWS Glue Developer Guide – Defining Crawlers & Incremental Crawls (`CRAWL_NEW_FOLDERS_ONLY`)*, https://docs.aws.amazon.com/glue/latest/dg/add-crawler.html
3. Amazon Web Services, *AWS Glue Developer Guide – AWS Glue Data Quality & DQDL Reference*, https://docs.aws.amazon.com/glue/latest/dg/dqdl.html
4. Amazon Web Services, *Amazon Athena User Guide – Top 10 Performance Tuning Tips & Workgroup Configuration*, https://docs.aws.amazon.com/athena/latest/ug/performance-tuning.html
5. Amazon Web Services, *Amazon Athena Pricing (`$5.00/TB`, `10 MB` minimum per query)*, https://aws.amazon.com/athena/pricing/
6. Amazon Web Services, *AWS Lambda Developer Guide – Using AWS Lambda with Amazon S3*, https://docs.aws.amazon.com/lambda/latest/dg/with-s3.html
7. Amazon Web Services, *AWS CloudFormation User Guide – Resource & Property Reference*, https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/template-reference.html
8. NYC Taxi and Limousine Commission (TLC), *TLC Trip Record Data (Yellow Taxi `2025-01` & Taxi Zone Lookup)*, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
9. ThS. Huỳnh Xuân Phụng, *AWS Hands-On Project – Student Guide & Evaluation Rubric (`261CLCO332779_04UTExMC`)*, Trường Đại học Công nghệ Kỹ thuật TP. Hồ Chí Minh (HCM-UTE), HK1 2026–2027.
