# BÁO CÁO ĐỒ ÁN MÔN HỌC ĐIỆN TOÁN ĐÁM MÂY

## 1. Giới thiệu

### 1.1. Bối cảnh và đặt vấn đề

Trong các bài toán phân tích dữ liệu phát sinh theo ngày, việc lưu trữ trực tiếp tập tin dạng văn bản như CSV hoặc JSON thường dẫn đến dung lượng phình to, cấu trúc cột khó kiểm soát và chi phí truy vấn tăng nhanh do công cụ phân tích phải quét toàn bộ dữ liệu trên đĩa. Ngược lại, cách tiếp cận truyền thống bằng máy chủ cơ sở dữ liệu quan hệ hoặc cụm Hadoop/Spark chạy liên tục trên EC2 lại đòi hỏi chi phí cố định lớn và dễ vượt ngưỡng tài nguyên cho phép trong môi trường học tập.

Để giải quyết đồng thời hai hạn chế trên, kiến trúc Data Lake không máy chủ trên AWS tách biệt hoàn toàn tầng lưu trữ (Amazon S3), tầng quản lý siêu dữ liệu (AWS Glue Data Catalog) và tầng truy vấn theo nhu cầu (Amazon Athena). Nhờ đó, hệ thống không phát sinh phí chờ máy chủ, chỉ tính phí theo dung lượng lưu trữ thực tế và lượng dữ liệu quét mỗi câu truy vấn, phù hợp với bài toán phân tích dữ liệu quy mô vừa và các ràng buộc của AWS Academy Learner Lab. Thông tin chung về đề tài và môi trường thực hiện được tổng hợp tại Bảng 1.1.

Bảng 1.1. Thông tin chung về đồ án thực hành

| Thông tin | Chi tiết |
| :--- | :--- |
| Môn học và lớp | Điện toán đám mây (261CLCO332779_04UTExMC), Học kỳ 1 năm học 2026 đến 2027 |
| Mã và tên đề tài | P620: Data Lake on Amazon S3 with AWS Glue Crawler and Amazon Athena |
| Giảng viên hướng dẫn | ThS. Huỳnh Xuân Phụng |
| Sinh viên thực hiện | Trịnh Văn Phú Hào (MSSV: 24110013) và Lê Đàm Nguyên (MSSV: 24110040, Nhóm trưởng) |
| Thời gian thực hiện | Từ 08/12/2026 đến 01/01/2027 (4 tuần) |
| Môi trường AWS | AWS Academy Learner Lab, Account ID 0567-4580-1691, Region us-east-1, IAM LabRole |
| Kho mã nguồn GitHub | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena |
| Video trình diễn trực tiếp | https://drive.google.com/drive/folders/1iFWkEUPjpvZWIEIJQYKI9Gnq-EquiBRR |
| Thư mục nộp cuối kỳ | `P620_24110013_24110040/` — đã đóng gói và commit trên GitHub (`main`): https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/tree/main/P620_24110013_24110040 (video demo `.mp4` dẫn qua `DEMO_VIDEO_LINK.txt` trên Google Drive) |

### 1.2. Mục tiêu và phạm vi đề tài

Theo yêu cầu của Đề tài P620 trong tài liệu hướng dẫn môn học [9], nhóm đặt mục tiêu hoàn thiện đầy đủ bốn sản phẩm chính trên bộ dữ liệu mở NYC Yellow Taxi tháng 01/2025 với tổng dung lượng dưới 5 GB. Thứ nhất, hệ thống xây dựng Data Lake phân vùng theo ngày (`dt=YYYY-MM-DD`) với luồng nạp tăng trưởng tự động thông qua S3 Event Notification, AWS Lambda và AWS Glue Crawler, sau đó chuyển đổi sang Apache Parquet (hai biến thể không nén NONE và nén SNAPPY) và khai thác qua hơn 10 câu SQL phân tích trên Amazon Athena. Thứ hai, nhóm xây dựng quy trình kiểm tra chất lượng dữ liệu gồm 13 luật DQDL trên AWS Glue Data Quality đối chiếu với truy vấn SQL kiểm lỗi để phát hiện các bản ghi sai lệch nghiệp vụ. Thứ ba, nhóm thực hiện đo đạc thực nghiệm nhằm đánh giá mức tiết kiệm dung lượng lưu trữ, lượng dữ liệu quét, thời gian thực thi và chi phí truy vấn giữa định dạng CSV và Parquet ở cả hai kịch bản quét toàn bảng và lọc theo một ngày. Thứ tư, hệ thống áp dụng tăng cường bảo mật bằng mã hóa SSE-KMS với khóa CMK, S3 Bucket Policy chặn truy cập không hợp lệ, kiểm thử bảo mật thực tế trên CloudShell và lập bảng đánh giá quyền tối thiểu cho Athena và Glue khi vận hành với `LabRole`.

### 1.3. Bộ dữ liệu thực nghiệm

Nghiên cứu sử dụng bộ dữ liệu mở của NYC Taxi and Limousine Commission (TLC) gồm tập tin chuyến đi `yellow_tripdata_2025-01.parquet` và bảng tra cứu khu vực `taxi_zone_lookup.csv` [8]. Trước khi tải lên đám mây, dữ liệu được tiền xử lý cục bộ bằng tập lệnh `scripts/prepare_nyc_taxi_data.py`. Từ 3.475.226 bản ghi gốc, tập lệnh lọc bỏ 22 bản ghi có thời điểm đón khách nằm ngoài tháng 01/2025, giữ lại đúng 3.475.204 dòng hợp lệ gồm 20 cột thuộc tính và cột phân vùng ngày `dt`.

Trong quá trình chuẩn bị dữ liệu, nhóm xử lý hai vấn đề kỹ thuật thường gặp với định dạng CSV. Các cột số nguyên có giá trị khuyết (`NULL`) được ép về kiểu `Int64` để tránh thư viện pandas tự chuyển sang số thực (ví dụ `1.0`), còn dấu phẩy nằm trong tên khu vực của `taxi_zone_lookup.csv` được chuẩn hóa trước để tránh lệch cột khi Athena đọc văn bản. Tập dữ liệu sau xử lý được tách thành hai phần: 29 ngày đầu (từ `2025-01-01` đến `2025-01-29`, gồm 3.208.359 dòng, dung lượng 324,53 MiB) phục vụ triển khai nền tảng ở Tuần 2, và 2 ngày cuối giữ lại (`2025-01-30` gồm 133.266 dòng và `2025-01-31` gồm 133.579 dòng, tổng 266.845 dòng) phục vụ kiểm thử nạp tăng trưởng ở Tuần 3 và đối chiếu toàn bộ 31 ngày ở Tuần 4. Tổng dung lượng CSV cho đủ 31 ngày là 351,46 MiB, thấp hơn nhiều so với giới hạn 5 GB.

## 2. Kiến trúc hệ thống

### 2.1. Sơ đồ kiến trúc tổng thể

Toàn bộ hệ thống được triển khai tại Region `us-east-1` (N. Virginia) trên tài khoản Learner Lab `0567-4580-1691` với kiến trúc tổng thể minh họa tại Hình 2.1. Nhóm tổ chức một S3 bucket duy nhất (`datalake-nyc-taxi-24110013-us-east-1`) chia thành ba vùng chức năng rõ ràng: vùng `raw/` lưu dữ liệu CSV gốc phân vùng theo ngày, vùng `processed/` lưu dữ liệu đã chuyển đổi sang Apache Parquet phục vụ phân tích, và vùng `athena-results/` lưu tạm kết quả truy vấn với chính sách tự xóa sau 14 ngày.

![Hình 2.1. Sơ đồ kiến trúc hệ thống Data Lake không máy chủ trên AWS tại Region us-east-1](architecture_diagram.png)

### 2.2. Luồng xử lý dữ liệu đầu cuối

Luồng dữ liệu trong Hình 2.1 vận hành tuần tự qua chín bước từ khâu nạp liệu đến trực quan hóa chi phí.

1. Dữ liệu chuyến xe CSV sau khi tách theo ngày được tải lên vùng `raw/trips/dt=YYYY-MM-DD/trips.csv` cùng bảng tra cứu `raw/zones/taxi_zone_lookup.csv` qua giao thức HTTPS kèm tiêu đề mã hóa SSE-KMS với đúng ARN khóa CMK.
2. Khi có tệp `.csv` mới ghi vào tiền tố `raw/trips/`, Amazon S3 tự động phát sự kiện `s3:ObjectCreated:*` sang hàm AWS Lambda [6].
3. Vì S3 Event Notification không gọi trực tiếp được Glue Crawler, hàm Lambda `nyc-taxi-trigger-crawler` (Python 3.11, dùng `LabRole`) kiểm tra điều kiện tiền tố, hậu tố rồi gọi API `glue:StartCrawler`, xử lý an toàn ngoại lệ `CrawlerRunningException` khi nhiều tệp được tải lên cùng lúc.
4. Glue Crawler `nyc-taxi-raw-crawler` quét tách biệt hai đường dẫn `raw/trips/` và `raw/zones/` để tránh gộp nhầm lược đồ khác nhau, kết hợp tùy chọn `CRAWL_NEW_FOLDERS_ONLY` giúp các lần chạy sau chỉ quét thư mục ngày mới.
5. Crawler cập nhật siêu dữ liệu bảng `trips` (kèm phân vùng `dt`) và bảng `zones` vào cơ sở dữ liệu `datalake_nyc_taxi_db` trong AWS Glue Data Catalog.
6. AWS Glue Data Quality thực thi bộ 13 luật DQDL trên bảng `trips_parquet_snappy` để chấm điểm chất lượng dữ liệu, đối chiếu song song với câu SQL kiểm lỗi trên Athena.
7. Amazon Athena thông qua Workgroup `datalake-analytics-wg` (Engine v3, giới hạn quét tối đa 1 GiB mỗi truy vấn) đọc lược đồ và danh sách phân vùng trực tiếp từ Glue Data Catalog.
8. Athena dùng lệnh `CREATE EXTERNAL TABLE` kết hợp `INSERT INTO` để chuyển đổi dữ liệu sang hai bảng Parquet (`trips_parquet_uncompressed` và `trips_parquet_snappy`) tại `processed/`, sau đó chạy bộ truy vấn phân tích có lọc phân vùng và lưu kết quả mã hóa SSE-KMS vào `athena-results/`.
9. Tập lệnh Python cục bộ sử dụng `boto3`, `pandas` và `matplotlib` tổng hợp chỉ số `DataScannedInBytes`, dung lượng tính phí (`Billed`), thời gian thực thi và xuất ba biểu đồ so sánh hiệu năng, chi phí và xu hướng 31 ngày.

### 2.3. Lựa chọn dịch vụ AWS

Các dịch vụ AWS được lựa chọn dựa trên ba tiêu chí: phù hợp mô hình không máy chủ, tuân thủ giới hạn tài khoản Learner Lab và tối ưu chi phí vận hành. Bảng 2.1 trình bày vai trò cụ thể của từng dịch vụ cùng lý do lựa chọn so với các phương án thay thế.

Bảng 2.1. Các dịch vụ AWS lựa chọn và lý do thiết kế

| Dịch vụ AWS | Vai trò trong hệ thống | Lý do lựa chọn và so sánh phương án thay thế |
| :--- | :--- | :--- |
| Amazon S3 | Lưu trữ ba vùng `raw/`, `processed/`, `athena-results/` | Độ bền 99,999999999% đa vùng sẵn sàng, chi phí thấp (khoảng 0,023 USD/GB mỗi tháng), hỗ trợ S3 Bucket Key, Lifecycle và Event Notification; gọn nhẹ và rẻ hơn EBS hoặc HDFS trên EC2 [1]. |
| AWS KMS (CMK) | Quản lý khóa đối xứng `alias/datalake-s3-kms` | Đáp ứng yêu cầu mã hóa SSE-KMS bằng CMK, cho phép giới hạn quyền dùng khóa cho `LabRole` và ép kiểm tra trực tiếp trong S3 Bucket Policy [1]. |
| AWS Glue Crawler và Data Catalog | Tự động phát hiện lược đồ và phân vùng ngày `dt` | Không cần dựng Hive Metastore riêng; chế độ `CRAWL_NEW_FOLDERS_ONLY` chỉ quét thư mục mới nên giảm đáng kể lượng DPU-hours tiêu thụ [2]. |
| AWS Glue Data Quality | Chạy 13 luật DQDL trên bảng Catalog | Tích hợp sẵn với Glue Data Catalog, không cần cài thêm công cụ ngoài trên EC2 hoặc cụm EMR [3]. |
| AWS Lambda (Python 3.11) | Trung gian nhận sự kiện S3 và kích hoạt Crawler | Chạy theo sự kiện, tính phí theo mili-giây (thực tế 0,00 USD), dùng trực tiếp `LabRole` và xử lý được tình huống tải nhiều tệp song song [6]. |
| Amazon Athena (Engine v3) | Chuyển đổi Parquet và chạy truy vấn SQL phân tích | Không cần duy trì cụm EMR hay Redshift, trả theo lượng dữ liệu quét (5 USD/TB) và khóa cứng trần 1 GiB mỗi truy vấn trên Workgroup [4]. |
| Amazon CloudWatch | Nhật ký Lambda, Alarm `Errors > 0` và Cost Dashboard | Gom log thực thi, cảnh báo lỗi tự động và bảng đối chiếu chi phí CSV và Parquet cùng chỉ số Lambda, Athena trên một giao diện giám sát. |
| AWS CloudFormation | Khai báo toàn bộ hạ tầng bằng 3 tệp YAML | Tái dựng nhất quán toàn bộ hệ thống qua `scripts/rebuild_all.sh`, gắn thẻ `Project`/`Owner` đồng bộ và dọn sạch bằng `scripts/cleanup_all.sh` [7]. |

### 2.4. Tuân thủ giới hạn Learner Lab, tính sẵn sàng và kiểm soát chi phí

Hệ thống tuân thủ đầy đủ các ràng buộc của AWS Academy Learner Lab [9]. Toàn bộ tài nguyên chỉ đặt tại Region `us-east-1` và dùng chung `LabRole` có sẵn, không khởi tạo IAM User, Group hoặc Role mới. Nhờ thiết kế không máy chủ hoàn toàn (0 EC2, 0 vCPU và 0 NAT Gateway), dự án tránh được giới hạn tối đa 9 máy ảo hoặc 32 vCPU cũng như chi phí duy trì NAT Gateway theo giờ. Glue Crawler chạy tuần tự (độ đồng thời bằng 1), Lambda nằm dưới giới hạn 10 lượt thực thi đồng thời, còn biểu đồ phân tích được xuất cục bộ bằng Python vì môi trường Learner Lab không cho đăng ký Amazon QuickSight.

Về độ sẵn sàng, các dịch vụ lõi gồm S3, KMS, Lambda, Glue và Athena đều là dịch vụ quản lý đa vùng sẵn sàng (Multi-AZ) của AWS nên loại bỏ điểm lỗi đơn ở tầng máy chủ. Để giữ chi phí an toàn trong ngân sách 50 USD, nhóm áp dụng năm lớp kiểm soát: bật S3 Bucket Key để giảm gần 99% số lượt gọi API KMS [1], đặt quy tắc S3 Lifecycle tự xóa kết quả tạm `athena-results/` sau 14 ngày và hủy phiên tải dở dang sau 1 ngày, áp trần `BytesScannedCutoffPerQuery = 1 GiB` trên Athena Workgroup, chuyển dữ liệu sang Parquet SNAPPY phân vùng theo ngày, và luôn nhấn End Lab sau mỗi phiên thao tác.

## 3. Triển khai hệ thống trên AWS

Quá trình xây dựng được chia thành bốn tuần tương ứng với ba stack CloudFormation và bốn nhánh mã nguồn Git (`main`, `develop`, `hao`, `nguyen`), cho phép tái dựng toàn bộ hạ tầng bằng lệnh `bash scripts/rebuild_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1`.

### 3.1. Tuần 1 (08/12/2026 đến 11/12/2026): Hạ tầng nền và chuẩn bị dữ liệu

Ở Tuần 1, nhóm triển khai stack `datalake-foundation` từ tệp `infrastructure/week1-foundation.yaml` [7]. Stack này khởi tạo khóa KMS CMK `alias/datalake-s3-kms` (`b153dc04-e8c3-47af-a7f3-4e533124da04`, thời gian chờ hủy 7 ngày), S3 Bucket `datalake-nyc-taxi-24110013-us-east-1` bật đủ bốn cờ Block Public Access kèm `BucketOwnerEnforced`, mã hóa mặc định SSE-KMS với `BucketKeyEnabled: true`, hai luật Lifecycle và ba luật `Explicit Deny` trong Bucket Policy. Stack cũng tạo Athena Workgroup `datalake-analytics-wg` sử dụng Engine v3, bật `EnforceWorkGroupConfiguration: true`, đặt giới hạn quét 1 GiB (1.073.741.824 byte), bắt buộc mã hóa kết quả `SSE_KMS` và đẩy chỉ số sang CloudWatch. Toàn bộ tài nguyên mang đồng nhất hai thẻ `Project=DataLake-S3-Glue-Athena` và `Owner=24110013-24110040` (xem Hình 3.1 và Hình 3.2).

![Hình 3.1. Stack datalake-foundation ở trạng thái UPDATE_COMPLETE trên AWS CloudFormation](../evidence/week1/cfn_stack.png)

![Hình 3.2. Cấu hình S3 Block Public Access và Bucket Policy gồm ba luật Explicit Deny](../evidence/week1/s3_permissions.png)

Sau khi triển khai, nhóm kiểm thử bảo mật trực tiếp trên CloudShell bằng `scripts/verify_week1_security.sh` và đạt 3 trên 3 kịch bản: hệ thống từ chối (`AccessDenied`) khi tải tệp không khai báo mã hóa hoặc dùng khóa mặc định `aws/s3`, chỉ chấp nhận tải lên kèm `BucketKey: True` khi truyền đúng ARN khóa CMK (Hình 3.3). Song song đó, tập lệnh `scripts/prepare_nyc_taxi_data.py` tách xong 3.475.204 dòng thành 29 ngày đầu và 2 ngày giữ lại, lưu bản đối chiếu tại `evidence/week1/dataset_manifest.json`.

![Hình 3.3. Kết quả kiểm thử thành công 3/3 kịch bản bảo mật S3 và KMS trên AWS CloudShell](../evidence/week1/security_probe.png)

### 3.2. Tuần 2 (12/12/2026 đến 18/12/2026): Nạp dữ liệu thô, Glue Crawler và chuyển đổi Parquet

Trong Tuần 2, tập lệnh `scripts/upload_week2_raw.sh` tải đủ 30 tệp (29 ngày CSV và bảng `zones`, tổng 324,54 MiB) lên S3 kèm tham số `--sse aws:kms --sse-kms-key-id`, và lệnh `head-object` xác nhận cả 30 tệp đều dùng đúng khóa CMK với `BucketKey=True`. Tiếp theo, nhóm triển khai stack `datalake-glue` (`infrastructure/week2-glue.yaml`) để tạo cơ sở dữ liệu `datalake_nyc_taxi_db` và Glue Crawler `nyc-taxi-raw-crawler` quét riêng hai nhánh `raw/trips/` và `raw/zones/` ở chế độ `CRAWL_NEW_FOLDERS_ONLY` với chính sách thay đổi lược đồ đặt là `LOG` [2]. Lần chạy đầu tiên hoàn tất sau 42 giây (0,121 DPU-hours) và tạo chính xác bảng `trips` (29 phân vùng) cùng bảng `zones`, như thể hiện ở Hình 3.4.

![Hình 3.4. Kết quả chạy AWS Glue Crawler lần đầu hoàn tất sau 42 giây với 2 bảng trong Data Catalog](../evidence/week2/glue_crawler_run.png)

Để chuyển đổi dữ liệu sang Apache Parquet mà vẫn giữ nguyên lớp bảo vệ Workgroup, nhóm dùng cặp lệnh `CREATE EXTERNAL TABLE` trỏ về `processed/parquet_uncompressed/` (`parquet.compression=NONE`) và `processed/parquet_snappy/` (`parquet.compression=SNAPPY`) kết hợp `INSERT INTO ... SELECT TRY_CAST(...)` trong `sql/00_ctas_parquet.sql`. Dung lượng lưu trữ trên S3 giảm từ 324,53 MiB (CSV) xuống 92,40 MiB (Parquet NONE) và 69,13 MiB (Parquet SNAPPY) (Hình 3.5), trong khi đối chiếu số dòng trên Athena khớp tuyệt đối 3.208.359 dòng trên cả ba lớp (Hình 3.6). Kết thúc Tuần 2, tập lệnh `scripts/benchmark_athena_week2.py` thực thi thành công 16 trên 16 truy vấn trong `sql/01_analytics_queries.sql` và ghi kết quả vào `evidence/week2/benchmark_results.csv`.

![Hình 3.5. Dung lượng lưu trữ S3 lớp processed cho 29 ngày giữa Parquet NONE (92,4 MB) và SNAPPY (69,1 MB)](../evidence/week2/s3_processed_sizes.png)

![Hình 3.6. Kết quả đối chiếu khớp 3.208.359 dòng và 29 ngày trên cả ba lớp lưu trữ ở Tuần 2](../evidence/week2/athena_row_check.png)

### 3.3. Tuần 3 (19/12/2026 đến 25/12/2026): Tự động hóa theo sự kiện, chất lượng dữ liệu và giám sát

Tuần 3 hoàn thiện mảnh ghép tự động hóa thông qua stack `datalake-automation` (`infrastructure/week3-automation.yaml`), nâng tổng số stack hoạt động song song của dự án lên ba stack (Hình 3.7). Stack khởi tạo hàm Lambda `nyc-taxi-trigger-crawler` (Python 3.11, `LabRole`, timeout 30 giây, RAM 128 MB) nhận cấu hình qua biến môi trường, gắn `AWS::Lambda::Permission` giới hạn đúng `SourceAccount` và `SourceArn` của S3 bucket, bật S3 Event Notification cho tiền tố `raw/trips/` và hậu tố `.csv` [6], tạo CloudWatch Alarm `nyc-taxi-trigger-crawler-errors` (`Errors > 0`) và Dashboard `datalake-nyc-taxi-dashboard`.

![Hình 3.7. AWS CloudFormation hiển thị đầy đủ ba stack của dự án ở trạng thái hoàn tất](../evidence/week3/cfn_automation_stack.png)

Khi chạy `scripts/upload_week3_incremental.sh` tải lên hai ngày giữ lại (`2025-01-30` và `2025-01-31`), S3 Event kích hoạt Lambda hai lượt liên tiếp với `Errors = 0`: lượt thứ nhất (533,57 ms) gọi `StartCrawler` thành công, còn lượt thứ hai (453,48 ms) bắt ngoại lệ `CrawlerRunningException` và bỏ qua an toàn (Hình 3.8). Sau khi Crawler hoàn tất, bảng `trips` có đủ 31 phân vùng. Tiếp đó, câu lệnh `INSERT INTO` trong `sql/02_week3_incremental_and_dq.sql` quét 26,659 MiB để nạp hai ngày mới vào `trips_parquet_snappy`, nâng tổng dữ liệu lên chính xác 3.475.204 dòng trên 31 ngày (Hình 3.9). Bộ 13 luật DQDL trên AWS Glue Data Quality đạt điểm số 69% (9 luật đạt, 4 luật không đạt), khớp hoàn toàn với kết quả câu SQL kiểm lỗi `DQ_SUMMARY` trên Athena.

![Hình 3.8. Nhật ký CloudWatch Logs của hàm Lambda xử lý sự kiện S3 và bắt an toàn CrawlerRunningException](../evidence/week3/lambda_trigger_logs.png)

![Hình 3.9. Kết quả kiểm tra trên Athena xác nhận khớp 3.475.204 dòng và 31 ngày sau nạp tăng trưởng](../evidence/week3/athena_incremental_check.png)

### 3.4. Tuần 4 (26/12/2026 đến 01/01/2027): Kiểm thử toàn bộ 31 ngày, trình diễn và dọn dẹp

Trong tuần cuối, công việc được phân tách rõ theo từng ngày từ 26/12 đến 30/12. Ngày 26/12, Trịnh Văn Phú Hào rà soát kho mã nguồn, khắc phục lỗi truyền tham số `rebuild_all.sh` trong `README.md`, cập nhật bốn nhãn trên `docs/architecture_diagram.drawio`, xuất lại ảnh PNG (1537x908 px), hoàn thiện tập lệnh dọn dẹp `scripts/cleanup_all.sh` và lập bảng đánh giá quyền tối thiểu cho `LabRole`. Cùng ngày, Lê Đàm Nguyên tách riêng `sql/03a_week4_sync_uncompressed_31days.sql` để bổ sung hai ngày giữ lại vào bảng `trips_parquet_uncompressed` (do ở Tuần 3 mới nạp tăng trưởng cho bảng nén SNAPPY), đồng thời viết `sql/03_week4_e2e_31days.sql` (17 truy vấn) và `scripts/generate_week4_charts.py`.

Ngày 27/12, hai thành viên bật Learner Lab để đồng bộ bảng `trips_parquet_uncompressed` lên đủ 31 ngày và quay trực tiếp toàn bộ video trình diễn trên AWS Console trước khi xóa tài nguyên (Hào trình bày phần kiến trúc, ba stack hạ tầng, bảo mật, CloudWatch và chi phí trong 4 phút 58 giây; Nguyên trình bày Athena 31 ngày, Parquet, Glue DQDL và biểu đồ phân tích trong 4 phút 26 giây). Ngày 28/12, nhóm hậu kỳ ghép video bằng `ffmpeg` đạt thời lượng 9 phút 25 giây (1280x720, 39,98 MiB, cân âm lượng -16 LUFS), chụp Cost Explorer (`01/12/2026 đến 28/12/2026`, tổng 0,77 USD) và kiểm chứng thẻ Tag qua `resourcegroupstaggingapi`; song song đó chạy đối chiếu ba lớp `Q11`, đo dung lượng S3 `processed/`, chạy benchmark đủ 17 truy vấn (`benchmark_results_31days.csv`) và xuất ba biểu đồ 300 DPI. Ngày 29/12/2026, Hào chạy `scripts/cleanup_all.sh` trên CloudShell xóa sạch ba stack cùng S3 bucket, chuyển khóa KMS sang trạng thái chờ xóa và lưu đủ sáu ảnh xác nhận; Nguyên tích hợp sáu ảnh dọn dẹp vào báo cáo và xuất bản DOCX/PDF. Ngày 30/12/2026, hai thành viên hoàn thiện chuẩn trình bày khoa học của báo cáo, rà soát gói nộp `P620_24110013_24110040` và hợp nhất nhánh `develop` vào `main`.

## 4. Bảo mật và đánh giá quyền tối thiểu

### 4.1. Quản lý danh tính trong điều kiện Learner Lab

Do môi trường AWS Academy Learner Lab không cho phép sinh viên khởi tạo IAM User, Group hoặc Role mới, mọi thành phần trong hệ thống (Glue Crawler, Lambda Trigger, CloudFormation và phiên truy vấn Athena) đều vận hành dưới `LabRole` (`arn:aws:iam::056745801691:role/LabRole`). Vì chính sách định danh của `LabRole` có phạm vi quyền tương đối rộng, nhóm bổ sung cơ chế kiểm soát chặt ở tầng Resource-based Policy gồm KMS Key Policy, S3 Bucket Policy và Lambda Resource Policy nhằm thu hẹp bề mặt rủi ro thực tế.

### 4.2. An ninh mạng

Vì toàn bộ kiến trúc sử dụng dịch vụ không máy chủ (S3, KMS, Lambda, Glue, Athena và CloudWatch) và không triển khai EC2, RDS hay VPC/NAT Gateway, hạng mục Security Group không áp dụng (N/A) và hệ thống không mở bất kỳ cổng TCP/UDP công khai nào ra `0.0.0.0/0`. Toàn bộ lưu lượng trao đổi với Amazon S3 đều bị ràng buộc phải đi qua kênh mã hóa HTTPS/TLS nhờ luật từ chối kết nối không bảo mật trong Bucket Policy.

### 4.3. Mã hóa dữ liệu và chính sách S3 Bucket

Khóa KMS CMK `alias/datalake-s3-kms` được đặt làm chuẩn mã hóa mặc định (SSE-KMS) cho S3 bucket kèm `BucketKeyEnabled: true`, áp dụng bắt buộc cho cả kết quả truy vấn trong Athena Workgroup `datalake-analytics-wg` [1]. Bucket bật đủ bốn tùy chọn chặn truy cập công khai (`BlockPublicAcls`, `BlockPublicPolicy`, `IgnorePublicAcls`, `RestrictPublicBuckets`) và áp chế độ sở hữu đối tượng `BucketOwnerEnforced` (vô hiệu hóa ACL cũ). Chính sách `DataLakeBucketPolicy` trong `infrastructure/week1-foundation.yaml` cưỡng chế ba luật `Explicit Deny` sau:

1. `DenyUnencryptedObjectUploads` chặn mọi thao tác `s3:PutObject` không gửi tiêu đề `s3:x-amz-server-side-encryption = aws:kms`.
2. `DenyWrongKmsKeyUploads` chặn mọi thao tác `s3:PutObject` sử dụng khóa mặc định `aws/s3` hoặc ARN khác với khóa CMK `alias/datalake-s3-kms`.
3. `DenyInsecureTransport` chặn toàn bộ thao tác `s3:*` thực hiện qua giao thức HTTP không mã hóa (`aws:SecureTransport = false`).

### 4.4. Quản lý thông tin nhạy cảm

Mã nguồn Python, YAML và Shell trong kho Git không chứa AWS Access Key, Secret Key hay Session Token. Hàm Lambda nhận tên Crawler và mẫu tiền tố, hậu tố thông qua biến môi trường (`CRAWLER_NAME`, `EXPECTED_PREFIX`, `EXPECTED_SUFFIX`). Tệp `.gitignore` loại trừ các tệp cấu hình và khóa nhạy cảm (`.aws/`, `*credentials*`, `*.pem`, `*.ppk`, `labsuser*`, `.env*`, `*.key`, `*.secret`) cùng dữ liệu nặng (`data_local/`, `*.parquet`, `*.csv`, ngoại trừ tệp kết quả benchmark nằm trong `evidence/`).

### 4.5. Đánh giá quyền tối thiểu cho Amazon Athena và AWS Glue

Để đáp ứng yêu cầu đánh giá quyền tối thiểu cho các dịch vụ phân tích trên nền tảng sử dụng `LabRole`, Bảng 4.1 đối chiếu quyền hiện hành trên Learner Lab với rủi ro nếu triển khai thực tế, bộ quyền tối thiểu khuyến nghị cho môi trường sản xuất và các biện pháp giảm thiểu mà nhóm đã áp dụng ngay trong dự án.

Bảng 4.1. Đánh giá quyền tối thiểu cho các thành phần sử dụng LabRole

| Thành phần | Quyền thực tế trên Learner Lab (`LabRole`) | Rủi ro khi vận hành thực tế | Bộ quyền tối thiểu đề xuất | Biện pháp giảm thiểu đã áp dụng |
| :--- | :--- | :--- | :--- | :--- |
| AWS Glue Crawler (`nyc-taxi-raw-crawler`) | Kế thừa quyền rộng trên S3, Glue và CloudWatch từ `LabRole` | Có thể đọc hoặc ghi nhầm sang bucket hoặc database khác nếu cấu hình sai | S3: chỉ `s3:GetObject`, `s3:ListBucket` trên `raw/trips/*` và `raw/zones/*`. Glue: chỉ thao tác trên `datalake_nyc_taxi_db`. KMS: chỉ `kms:Decrypt`, `kms:DescribeKey` trên CMK. Logs: chỉ ghi vào `/aws-glue/crawlers`. | Cố định hai `S3Targets` riêng biệt, khóa `SchemaChangePolicy` ở chế độ `LOG`, và KMS Key Policy chỉ mở đúng năm hành động mật mã cho `LabRole`. |
| Amazon Athena (`datalake-analytics-wg`) | Dùng chung phiên `LabRole` có toàn quyền Athena, S3 và Glue | Có thể chạy truy vấn không giới hạn dung lượng, tắt mã hóa kết quả hoặc ghi đè vùng `raw/` | Athena: chỉ `StartQueryExecution`, `GetQueryExecution`, `GetQueryResults` giới hạn theo tag trên Workgroup. S3: chỉ đọc `raw/*`, đọc ghi `processed/*` và `athena-results/*`. KMS: giới hạn điều kiện `kms:ViaService = s3.us-east-1.amazonaws.com`. | Bật `EnforceWorkGroupConfiguration: true` khóa cứng trần 1 GiB và mã hóa `SSE_KMS`; S3 Bucket Policy chặn mọi lệnh ghi sai khóa hoặc qua HTTP. |
| AWS Lambda (`nyc-taxi-trigger-crawler`) | Gán `LabRole` (rộng hơn nhu cầu của một hàm kích hoạt) | Nếu mã nguồn bị lợi dụng có thể gọi các API AWS ngoài phạm vi Glue | Glue: duy nhất `glue:StartCrawler` trên ARN `nyc-taxi-raw-crawler`. Logs: chỉ ghi vào `/aws/lambda/nyc-taxi-trigger-crawler`. Không cấp quyền đọc ghi S3 hay KMS vì hàm chỉ đọc tên key từ sự kiện. | `AWS::Lambda::Permission` ràng buộc đúng `Principal`, `SourceAccount` và `SourceArn` của bucket; mã hàm kiểm tra chặt tiền tố `raw/trips/` và hậu tố `.csv`. |
| AWS KMS CMK (`alias/datalake-s3-kms`) | Key Policy tách biệt giữa `root` (quản trị) và `LabRole` (mật mã) | Gộp toàn quyền `kms:*` cho vai trò ứng dụng có thể dẫn đến xóa hoặc vô hiệu hóa khóa | Tách riêng Key Admin Role cho các quyền quản trị khóa (`Create*`, `ScheduleKeyDeletion`, `PutKeyPolicy`); các Service Role chỉ giữ năm quyền mật mã kèm điều kiện `kms:ViaService`. | Đã tách rõ hai mệnh đề trong `week1-foundation.yaml`: chỉ `root` có `kms:*`, còn `LabRole` chỉ giữ năm quyền mật mã tối thiểu. |

Kết quả phân tích ở Bảng 4.1 cho thấy dù Learner Lab không cho phép tạo riêng ba IAM Role (`GlueCrawlerRole`, `LambdaTriggerRole`, `AthenaAnalystRole`), việc kết hợp kiểm soát ở tầng tài nguyên (KMS Key Policy, S3 Bucket Policy, Lambda Permission) với cơ chế cưỡng chế của Athena Workgroup đã kiểm soát hiệu quả các rủi ro chính, và ma trận quyền tối thiểu sẵn sàng áp dụng khi chuyển sang môi trường AWS sản xuất.

## 5. Kiểm thử, chất lượng dữ liệu và giám sát

### 5.1. Ma trận kịch bản kiểm thử hệ thống

Nhóm thiết kế sáu nhóm kịch bản kiểm thử bao phủ từ bảo mật tầng lưu trữ, tự động hóa thu thập dữ liệu, toàn vẹn số dòng, hiệu năng truy vấn đến đánh giá chất lượng dữ liệu. Kết quả thực nghiệm cho từng nhóm kịch bản được tổng hợp trong Bảng 5.1.

Bảng 5.1. Ma trận kịch bản kiểm thử tổng thể hệ thống

| Nhóm kiểm thử | Kịch bản thực hiện | Kết quả kỳ vọng | Kết quả đo thực tế |
| :--- | :--- | :--- | :--- |
| Bảo mật S3 và KMS | Chạy `verify_week1_security.sh` với ba trường hợp: không mã hóa, khóa `aws/s3` và đúng CMK ARN | Từ chối hai trường hợp đầu (`AccessDenied`), chấp nhận trường hợp ba (`BucketKey: True`) | Đạt 3/3 kịch bản (`evidence/week1/security_probe.png`). |
| Catalog và Crawler | Quét riêng `raw/trips/` và `raw/zones/` ở Tuần 2 (29 ngày) và nạp tăng trưởng Tuần 3 (+2 ngày) | Tạo đúng 2 bảng không gộp lỗi, tăng từ 29 lên 31 phân vùng | Đạt (42 giây lần đầu, cập nhật đủ 31 phân vùng sau tăng trưởng). |
| Luồng sự kiện và đồng thời | Tải đồng thời hai ngày giữ lại (`2025-01-30`, `2025-01-31`) kích hoạt Lambda | Lambda không phát sinh lỗi (`Errors = 0`), bắt `CrawlerRunningException` trả `already_running` | Đạt (2 lượt gọi, 0 lỗi, thời gian 533,57 ms và 453,48 ms). |
| Toàn vẹn 31 ngày | So sánh `COUNT(*)` và `COUNT(DISTINCT dt)` giữa `raw_csv`, `parquet_uncompressed`, `parquet_snappy` | Cả ba lớp khớp chính xác 3.475.204 dòng trên 31 ngày | Đạt 100% (`Q11`, mã chạy `83f1a84d-b9be-4679-9bda-75249abb89d1`, 2,036 giây, quét 351,19 MB). |
| Hiệu năng và chi phí SQL | Chạy đối chứng CSV, Parquet NONE và Parquet SNAPPY (quét toàn bảng và lọc 1 ngày) cùng 10 câu phân tích | 100% thành công (`SUCCEEDED`), Parquet SNAPPY giảm trên 95% dữ liệu quét | Tuần 2: 16/16 thành công (-96,46% toàn bảng, -99,85% 1 ngày). Tuần 4: 17/17 thành công (-96,47% toàn bảng, -99,87% 1 ngày, tổng 0,004612 USD). |
| Chất lượng dữ liệu | Chạy 13 luật Glue DQDL và câu SQL `DQ_SUMMARY` đối chiếu trên toàn bộ 31 ngày | Phát hiện chính xác bản ghi vi phạm nghiệp vụ, khớp số liệu giữa hai công cụ | Đạt (điểm chất lượng 69%, 9 đạt, 4 không đạt, khớp 100% với `DQ_SUMMARY`). |

### 5.2. Kết quả đối chứng hiệu năng và chi phí giữa CSV và Parquet

Ở mốc đối chứng Tuần 2 trên 29 ngày dữ liệu (3.208.359 dòng, nguồn `evidence/week2/benchmark_results.csv`), dung lượng lưu trữ S3 giảm từ 324,53 MiB (CSV) xuống 92,40 MiB với Parquet không nén (-71,53%) và xuống 69,13 MiB với Parquet nén SNAPPY (-78,70%). Tổng chi phí cho 16 truy vấn ở Tuần 2 là 0,002735 USD theo đơn giá Athena 5,00 USD/TB và sàn tính phí tối thiểu 10 MB mỗi truy vấn [5]. Số liệu chi tiết cho sáu câu truy vấn đối chứng `Q00a` đến `Q00f` ở mốc 29 ngày được trình bày tại Bảng 5.2.

Bảng 5.2. Kết quả đối chứng truy vấn CSV và Parquet ở mốc 29 ngày (Tuần 2)

| Truy vấn | Kịch bản | Scanned (MiB) | Billed (MiB, tối thiểu 10) | Giảm quét so với CSV | Exec (ms) | Chi phí (USD) | Giảm chi phí |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan` | CSV quét toàn bảng | 324,533 | 324,53 | 0,00% | 1.675 | 0,001547 | 0,00% |
| `Q00b_parquet_uncomp_full_scan` | Parquet NONE toàn bảng | 13,060 | 13,06 | -95,98% | 1.364 | 0,000062 | -95,99% |
| `Q00c_parquet_snappy_full_scan` | Parquet SNAPPY toàn bảng | 11,479 | 11,48 | -96,46% | 1.114 | 0,000055 | -96,44% |
| `Q00d_csv_partition_1day` | CSV lọc 1 ngày | 14,023 | 14,02 | -95,68% | 952 | 0,000067 | -95,67% |
| `Q00e_parquet_uncomp_partition_1day` | Parquet NONE lọc 1 ngày | 0,551 | 10,00 | -99,83% | 637 | 0,000048 | -96,90% |
| `Q00f_parquet_snappy_partition_1day` | Parquet SNAPPY lọc 1 ngày | 0,491 | 10,00 | -99,85% | 590 | 0,000048 | -96,90% |

Ở Tuần 4, sau khi đồng bộ toàn bộ ba lớp lưu trữ lên đủ 31 ngày, truy vấn kiểm chứng `Q11` trên Athena Engine v3 xác nhận cả `raw_csv`, `parquet_uncompressed` và `parquet_snappy` đều khớp tuyệt đối 3.475.204 dòng và 31 phân vùng mà không mất hay trùng lặp bản ghi (Hình 5.1). Dung lượng đo thực tế trên S3 Console cho lớp `processed/` (Hình 5.2 và Bảng 5.3) ghi nhận `parquet_uncompressed/` chiếm 99,1 MB (-71,80% so với CSV) và `parquet_snappy/` chiếm 74,3 MB (-78,86% so với CSV), mỗi lớp gồm 60 đối tượng.

Bảng 5.3. So sánh dung lượng lưu trữ S3 ở mốc 31 ngày (Tuần 4)

| Lớp lưu trữ (31 ngày tháng 01/2025) | Thư mục S3 | Số dòng | Số tệp | Dung lượng thực đo | Giảm so với CSV |
| :--- | :--- | :---: | :---: | :---: | :---: |
| Raw CSV (`trips`) | `raw/trips/` | 3.475.204 | 31 | 351,46 MiB (thêm 0,01 MiB `zones`) | 0,00% (Mốc gốc) |
| Parquet không nén (`NONE`) | `processed/parquet_uncompressed/` | 3.475.204 | 60 | 99,1 MB | -71,80% |
| Parquet nén (`SNAPPY`) | `processed/parquet_snappy/` | 3.475.204 | 60 | 74,3 MB | -78,86% |

![Hình 5.1. Kết quả đối chiếu 3 lớp lưu trữ khớp 3.475.204 dòng và 31 ngày trên Amazon Athena (Q11)](../evidence/week4/athena_e2e_31days_reconcile.png)

![Hình 5.2. Dung lượng S3 lớp processed cho 31 ngày gồm parquet_snappy (74,3 MB) và parquet_uncompressed (99,1 MB)](../evidence/week4/s3_processed_31days_sizes.png)

Kết quả chạy bộ 17 truy vấn kiểm thử tổng thể trên đủ 31 ngày (`evidence/week4/benchmark_results_31days.csv`) đạt tỷ lệ thành công 17 trên 17 với tổng chi phí 0,004612 USD. Sáu câu đối chứng trọng tâm được tổng hợp trong Bảng 5.4 và trực quan hóa qua Hình 5.3 và Hình 5.4.

Bảng 5.4. Kết quả đối chứng truy vấn CSV và Parquet ở mốc 31 ngày (Tuần 4)

| Truy vấn | Kịch bản | Scanned (MiB) | Billed (MiB, tối thiểu 10) | Giảm quét so với CSV | Exec (ms) | Chi phí (USD) | Giảm chi phí |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Q00a_csv_full_scan_31d` | CSV quét toàn bảng | 351,192 | 351,19 | 0,00% | 1.548 | 0,001675 | 0,00% |
| `Q00b_parquet_uncomp_full_scan_31d` | Parquet NONE toàn bảng | 14,055 | 14,05 | -96,00% | 1.253 | 0,000067 | -96,00% |
| `Q00c_parquet_snappy_full_scan_31d` | Parquet SNAPPY toàn bảng | 12,398 | 12,40 | -96,47% | 1.259 | 0,000059 | -96,48% |
| `Q00d_csv_partition_1day_31d` | CSV lọc 1 ngày | 13,307 | 13,31 | -96,21% | 1.009 | 0,000063 | -96,24% |
| `Q00e_parquet_uncomp_partition_1day_31d` | Parquet NONE lọc 1 ngày | 0,498 | 10,00 | -99,86% | 656 | 0,000048 | -97,13% |
| `Q00f_parquet_snappy_partition_1day_31d` | Parquet SNAPPY lọc 1 ngày | 0,460 | 10,00 | -99,87% | 518 | 0,000048 | -97,13% |

![Hình 5.3. Biểu đồ so sánh dung lượng lưu trữ S3 và lượng dữ liệu quét trên Athena giữa CSV và Parquet](../evidence/week4/chart_01_storage_and_scan_comparison.png)

![Hình 5.4. Biểu đồ thời gian thực thi Athena và tác động của ngưỡng tính phí tối thiểu 10 MB mỗi truy vấn](../evidence/week4/chart_02_cost_and_latency_comparison.png)

Từ số liệu Bảng 5.2, Bảng 5.4 và Hình 5.3, Hình 5.4 có thể rút ra hai nhận xét kỹ thuật quan trọng. Thứ nhất, chuyển đổi từ định dạng hướng dòng (CSV) sang định dạng hướng cột (Parquet SNAPPY) cho phép Athena chỉ đọc đúng hai đến ba cột nằm trong mệnh đề `SELECT` và `WHERE` (Column Projection) [4], giúp giảm trên 96% lượng dữ liệu quét toàn bảng và rút ngắn thời gian thực thi (từ 1.675 ms xuống 1.114 ms ở mốc 29 ngày, và từ 1.548 ms xuống 1.259 ms ở mốc 31 ngày). Thứ hai, khi kết hợp lọc phân vùng theo ngày (`WHERE dt = '...'`), lượng dữ liệu quét thực tế chỉ còn 0,460 đến 0,491 MiB (thời gian 518 đến 590 ms, giảm hơn 99,8% so với quét toàn bảng CSV). Tuy vậy, do Athena áp mức sàn tính phí 10 MB mỗi truy vấn [5], dung lượng bị tính tiền dừng ở ngưỡng 10,00 MiB (0,000048 USD mỗi truy vấn). Điều này chứng tỏ ở quy mô dữ liệu dưới 5 GB, phân vùng theo ngày là độ mịn hợp lý; việc tách nhỏ hơn theo giờ sẽ làm tăng số tệp nhỏ và độ trễ đọc siêu dữ liệu mà không mang lại thêm lợi ích về chi phí.

### 5.3. Kết quả phân tích nghiệp vụ NYC Yellow Taxi

Bộ 10 câu SQL phân tích (`Q01` đến `Q10`) chạy trên lớp Parquet SNAPPY cho thấy bức tranh rõ nét về hoạt động vận tải hành khách tại New York trong tháng 01/2025. Xét theo phân bố địa lý (`Q05`), quận Manhattan chiếm tỷ trọng doanh thu áp đảo với 75,05%, tiếp theo là Queens với 22,00% (chủ yếu phát sinh từ hai sân bay JFK và LaGuardia) và Brooklyn đạt 1,99%. Về điểm đón và tuyến hành trình (`Q03`, `Q04`, `Q09`), Midtown Center dẫn đầu về mật độ lượt đón (156.310 chuyến trong 29 ngày), JFK Airport dẫn đầu về tổng doanh thu (9,95 triệu USD), còn tuyến có tần suất cao nhất là từ Upper East Side South sang Upper East Side North. Phân tích hành vi thanh toán (`Q07`) cho thấy giao dịch qua thẻ tín dụng chiếm ưu thế với tỷ lệ tiền thưởng (tip) trung bình 26,8% (tương đương 4,11 USD mỗi chuyến), trong khi thanh toán tiền mặt ghi nhận mức 0,0% do đồng hồ cước không lưu tiền thưởng tiền mặt.

Xét diễn biến toàn tháng 31 ngày (`Q01`, `Q06`, `Q08`, `Q10`), hệ thống ghi nhận tổng cộng 3.475.204 chuyến đi với tổng doanh thu 89,00 triệu USD. Biểu đồ chuỗi thời gian tại Hình 5.5 cho thấy ba thời điểm có tỷ lệ bản ghi bất thường tăng đột biến vào các ngày 20/01 (6,72%), 30/01 (7,37%) và 31/01 (9,23%), trùng khớp trực tiếp với các lỗi nghiệp vụ được chỉ ra ở bước kiểm tra chất lượng dữ liệu.

![Hình 5.5. Xu hướng số chuyến và doanh thu 31 ngày NYC Yellow Taxi tháng 01/2025 kèm hai ngày giữ lại và các mốc bất thường](../evidence/week4/chart_03_daily_trips_revenue_31days.png)

### 5.4. Kết quả kiểm tra chất lượng dữ liệu

Bộ 13 luật DQDL (`sql/dqdl_trips_ruleset.dqdl`) thực thi trên toàn bộ 3.475.204 dòng của bảng `trips_parquet_snappy` trên AWS Glue Data Quality [3] (mã phiên chạy `dqrun-74390d0d18462012013ffadfe89ff836f8421616`) trả về điểm chất lượng 69% với 9 luật đạt và 4 luật không đạt (Hình 5.6). Kết quả này trùng khớp hoàn toàn với câu SQL kiểm lỗi `DQ_SUMMARY` chạy đối chiếu trên Athena (quét 64,412 MiB, xem Hình 5.7) và được tóm tắt tại Bảng 5.5.

Bảng 5.5. Kết quả đánh giá 13 luật chất lượng dữ liệu trên AWS Glue Data Quality

| Nhóm luật hoặc chỉ tiêu | Quy tắc kiểm tra | Kết quả đo thực tế | Đánh giá và nguyên nhân |
| :--- | :--- | :--- | :--- |
| Toàn vẹn cấu trúc (7 luật) | `RowCount = 3475204`, `ColumnCount = 21`, `IsComplete` cho 5 cột khóa (`dt`, thời điểm đón trả, mã vùng đón trả) | 0 giá trị khuyết trên các cột bắt buộc, đủ 3.475.204 dòng và 21 cột | Đạt (7/7) |
| Miền giá trị và quãng đường (2 luật) | `vendorid in [1,2,6,7]`, `trip_distance >= 0` (ngưỡng >= 0,99) | `vendorid` hợp lệ 100%; có 90.893 dòng `trip_distance <= 0` (chủ yếu bằng 0, không âm) | Đạt (2/2) |
| Luật 10: Giá cước âm | `fare_amount >= 0` với ngưỡng >= 0,95 | 144.118 dòng nhỏ hơn 0 (4,15%, giá trị nhỏ nhất -900,0) | Không đạt (giao dịch hoàn hoặc hủy cước trong dữ liệu gốc TLC) |
| Luật 11: Tổng tiền âm | `total_amount >= 0` với ngưỡng >= 0,95 | 63.037 dòng nhỏ hơn 0 (1,81%, giá trị nhỏ nhất -901,0) | Không đạt (bản ghi hoàn tiền hoặc tranh chấp cước) |
| Luật 12: Số hành khách | `passenger_count > 0` với ngưỡng >= 0,80 | 24.656 dòng <= 0 kèm tỷ lệ lớn giá trị `NULL` | Không đạt (nhà cung cấp không ghi nhận số khách ở một phần dữ liệu) |
| Luật 13: Logic thời gian | `CustomSql`: số dòng `dropoff < pickup` <= 100 | Phát hiện 124 dòng vượt ngưỡng 100 | Không đạt (sai lệch đồng hồ trên thiết bị định vị xe) |

Nhóm chủ động giữ nguyên mức điểm thực tế 69% thay vì nới lỏng ngưỡng kiểm tra để ép đạt 100%, bởi mục tiêu cốt lõi của lớp Data Quality là phát hiện và cô lập chính xác dữ liệu nhiễu trước khi đưa sang tầng báo cáo quản trị hoặc xây dựng tầng `curated/`.

![Hình 5.6. Kết quả chạy 13 luật chất lượng dữ liệu trên AWS Glue Data Quality đạt điểm số 69%](../evidence/week3/glue_dqdl_results.png)

![Hình 5.7. Truy vấn SQL DQ_SUMMARY trên Amazon Athena đối chiếu khớp số lượng bản ghi vi phạm](../evidence/week3/athena_dq_checks.png)

### 5.5. Giám sát vận hành trên Amazon CloudWatch

Hệ thống giám sát tập trung được thiết lập trên Amazon CloudWatch qua ba lớp. Ở tầng nhật ký, nhóm log `/aws/lambda/nyc-taxi-trigger-crawler` ghi nhận đầy đủ hai lượt thực thi khi tải dữ liệu tăng trưởng (thời gian chạy 533,57 ms và 453,48 ms, bộ nhớ cực đại 90 MB trên 128 MB, không có lỗi). Ở tầng cảnh báo, CloudWatch Alarm `nyc-taxi-trigger-crawler-errors` theo dõi ngưỡng `Errors > 0` trong chu kỳ 300 giây duy trì trạng thái `OK` xuyên suốt quá trình vận hành. Ở tầng trực quan hóa, bảng điều khiển `datalake-nyc-taxi-dashboard` cấu hình khung thời gian một tuần (`1w`) hiển thị đồng nhất bảng đối chiếu chi phí CSV và Parquet (`Q00a` đến `Q00f`), đồ thị số lượt gọi, lỗi, độ trễ của Lambda và chỉ số `ProcessedBytes` của Athena trên cùng một màn hình (Hình 5.8).

![Hình 5.8. Bảng giám sát CloudWatch Dashboard datalake-nyc-taxi-dashboard trên khung thời gian 1 tuần](../evidence/week3/cloudwatch_dashboard.png)

## 6. Quản lý chi phí, tối ưu hóa và dọn dẹp tài nguyên

### 6.1. Báo cáo chi phí thực tế từ AWS Cost Explorer

Tính đến ngày 28/12/2026 (giai đoạn từ 01/12/2026 đến 28/12/2026, sau khi hoàn thành triển khai, kiểm thử 31 ngày và quay video trình diễn trực tiếp), tổng chi phí tích lũy của toàn bộ dự án là 0,77 USD trên hạn mức 50,00 USD của Learner Lab, tương đương 1,54% ngân sách. Chi tiết phát sinh theo từng dịch vụ giữa mốc Tuần 3 (Hình 6.1) và mốc Tuần 4 (Hình 6.2) được thống kê trong Bảng 6.1.

Bảng 6.1. Chi phí tích lũy theo dịch vụ từ AWS Cost Explorer

| Dịch vụ AWS | Chi phí tích lũy đến Tuần 3 (23/12/2026) | Chi phí thực tế Tuần 4 (28/12/2026) | Diễn giải phát sinh |
| :--- | :---: | :---: | :--- |
| AWS KMS | 0,41 USD | 0,56 USD | Phí duy trì 1,00 USD/tháng cho một khóa CMK (khoảng 0,033 USD/ngày); phí gọi API gần bằng 0 nhờ S3 Bucket Key. |
| AWS Glue | 0,15 USD | 0,15 USD | Chi phí chạy Glue Crawler (0,121 DPU-hours lần đầu và một lần quét tăng trưởng) cùng một phiên Glue DQDL. |
| Amazon CloudWatch | 0,01 USD | 0,02 USD | Dashboard `datalake-nyc-taxi-dashboard`, Alarm và lưu trữ Logs Lambda. |
| Amazon Athena | 0,02 USD | 0,02 USD | Toàn bộ lệnh DDL, `INSERT INTO` chuyển Parquet và các lượt benchmark 29 ngày, 31 ngày (5,00 USD/TB). |
| Amazon S3 | 0,01 USD | 0,01 USD | Lưu trữ dưới 600 MiB gồm `raw/` (351,46 MiB), `processed/` (173,4 MB) và `athena-results/`. |
| Lambda, CloudFormation, CloudShell, SNS, Thuế | 0,00 USD | 0,00 USD | Nằm trong hạn mức miễn phí hoặc quá nhỏ không làm tròn. |
| Tổng cộng | 0,60 USD | 0,77 USD | Chỉ chiếm 1,54% ngân sách 50,00 USD của Learner Lab. |

Do tài khoản Learner Lab là tài khoản thành viên chịu ràng buộc Service Control Policy (SCP), nhóm không thể bật tính năng User-defined Cost Allocation Tags trên giao diện Cost Explorer và dịch vụ Resource Explorer trả về `AccessDenied`. Để kiểm chứng tính đầy đủ của việc gắn thẻ tài nguyên, nhóm chạy trực tiếp lệnh `aws resourcegroupstaggingapi get-resources --region us-east-1 --tag-filters Key=Project,Values=DataLake-S3-Glue-Athena` trên CloudShell, xác nhận các tài nguyên chính (`datalake-foundation`, `datalake-glue`, `datalake-automation`, `datalake-nyc-taxi-dashboard`) đều mang đủ hai thẻ `Project = DataLake-S3-Glue-Athena` và `Owner = 24110013-24110040`, như minh họa ở Hình 6.3.

![Hình 6.1. AWS Cost Explorer giai đoạn Tuần 3 ghi nhận tổng tích lũy 0,60 USD trên 50,00 USD](../evidence/week3/cost_explorer_week3.png)

![Hình 6.2. AWS Cost Explorer Tuần 4 (01/12/2026 đến 28/12/2026) phân theo dịch vụ với tổng 0,77 USD](../evidence/week4/cost_explorer_by_service.png)

![Hình 6.3. Kiểm chứng gắn đủ thẻ Project và Owner trên toàn bộ tài nguyên qua CloudShell](../evidence/week4/cost_explorer_by_tag.png)

### 6.2. Phân tích các kỹ thuật tối ưu hóa chi phí

Mức chi phí thấp 0,77 USD trong suốt bốn tuần đạt được nhờ phối hợp đồng bộ năm kỹ thuật tối ưu. Trước hết, chuyển đổi dữ liệu sang Parquet nén SNAPPY giảm 78,86% dung lượng lưu trữ S3 ở mốc 31 ngày (từ 351,46 MiB xuống 74,3 MB) và giảm 96,47% lượng dữ liệu Athena phải quét khi truy vấn toàn bảng (từ 351,19 MiB xuống 12,40 MiB). Tiếp theo, phân vùng dữ liệu theo ngày (`dt=YYYY-MM-DD`) giúp truy vấn lọc một ngày chỉ quét 0,460 MiB (-99,87%, thời gian 518 ms) trong khi vẫn cân bằng tốt với ngưỡng tính phí sàn 10 MB của Athena [5]. Ở tầng mã hóa, kích hoạt `S3 Bucket Key` cho SSE-KMS cắt giảm khoảng 99% số lượt gọi `kms:GenerateDataKey` và `kms:Decrypt` khi đọc ghi hàng loạt tệp Parquet, giúp chi phí KMS chủ yếu chỉ còn phí duy trì khóa cố định [1]. Ở tầng vận hành, quy tắc S3 Lifecycle tự hủy phiên tải multipart treo sau 1 ngày và xóa kết quả tạm `athena-results/` sau 14 ngày, kết hợp giới hạn `BytesScannedCutoffPerQuery = 1 GiB` (tối đa khoảng 0,005 USD mỗi câu truy vấn) để ngăn ngừa rủi ro quét nhầm. Sau cùng, chế độ quét tăng trưởng `CRAWL_NEW_FOLDERS_ONLY` của Glue Crawler cùng mô hình không máy chủ loại bỏ hoàn toàn chi phí chờ của EC2, EMR và NAT Gateway.

### 6.3. Quy trình và minh chứng dọn dẹp tài nguyên

Sau khi hoàn tất quay video trình diễn và xuất số liệu Cost Explorer, nhóm thực hiện dọn dẹp sạch toàn bộ tài nguyên vào ngày 29/12/2026 để chấm dứt mọi chi phí định kỳ (nhất là phí duy trì khóa KMS 1,00 USD/tháng và phí lưu trữ S3). Trên AWS CloudShell, nhóm đồng bộ mã nguồn từ nhánh `hao` (Hình 6.4) và thực thi tập lệnh `bash scripts/cleanup_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1` kèm xác nhận `DELETE` (Hình 6.5) theo đúng thứ tự phụ thuộc bốn bước:

1. Xóa stack `datalake-automation` (gồm Lambda, Permission, Alarm và CloudWatch Dashboard).
2. Xóa stack `datalake-glue` (gồm Glue Crawler và Glue Database).
3. Làm trống toàn bộ đối tượng trong S3 bucket bằng lệnh `aws s3 rm s3://datalake-nyc-taxi-24110013-us-east-1 --recursive` để tránh lỗi `DELETE_FAILED` khi xóa bucket.
4. Xóa stack `datalake-foundation` (xóa S3 Bucket, Athena Workgroup và đưa khóa KMS CMK `b153dc04-e8c3-47af-a7f3-4e533124da04` sang trạng thái `PendingDeletion` với hạn hủy `2027-01-05`, ngừng tính phí ngay lập tức) rồi nhấn End Lab.

Kết quả kiểm chứng độc lập trên giao diện web và dòng lệnh xác nhận hệ thống còn 0 S3 bucket (Hình 6.6), 0 stack dự án đang chạy trên CloudFormation (chỉ còn stack hệ thống mặc định của Learner Lab, Hình 6.7), khóa KMS CMK đã chuyển sang trạng thái chờ xóa `Pending deletion` (Hình 6.8), và đối chứng tổng hợp trên CloudShell khớp hoàn toàn cả ba dịch vụ (Hình 6.9).

![Hình 6.4. CloudShell đồng bộ nhánh hao để kéo tập lệnh cleanup_all.sh ngày 29/12/2026](../evidence/week4/cleanup_cloudshell_git_sync.png)

![Hình 6.5. CloudShell xác nhận DELETE và thực thi cleanup_all.sh xóa lần lượt ba stack và đối tượng S3](../evidence/week4/cleanup_cloudshell_run.png)

![Hình 6.6. Giao diện S3 Console xác nhận 0 bucket sau khi hoàn tất dọn dẹp ngày 29/12/2026](../evidence/week4/cleanup_s3_empty.png)

![Hình 6.7. Giao diện CloudFormation Console xác nhận 0 stack dự án còn hoạt động](../evidence/week4/cleanup_stacks_deleted.png)

![Hình 6.8. Giao diện KMS Console xác nhận khóa b153dc04 chuyển sang trạng thái Pending deletion](../evidence/week4/cleanup_kms_pending.png)

![Hình 6.9. AWS CloudShell đối chứng đồng thời ListStacks, danh sách S3 trống và KMS DescribeKey PendingDeletion](../evidence/week4/cleanup_cloudshell_verify.png)

## 7. Sự cố thực tế, bài học kinh nghiệm và kết luận

### 7.1. Sự cố thực tế và bài học kinh nghiệm

Trong quá trình xây dựng trực tiếp trên AWS Learner Lab, nhóm gặp và tự xử lý nhiều sự cố kỹ thuật liên quan đến đặc thù dịch vụ AWS và dữ liệu thực tế. Toàn bộ các sự cố tiêu biểu cùng nguyên nhân gốc rễ và hướng khắc phục được tổng hợp trong Bảng 7.1.

Bảng 7.1. Tổng hợp sự cố thực tế và giải pháp khắc phục

| Tuần | Sự cố gặp phải | Nguyên nhân gốc rễ | Cách khắc phục và bài học rút ra |
| :---: | :--- | :--- | :--- |
| 1 | Biểu tượng AWS KMS trên `draw.io` xuất ra PNG bị khung đỏ rỗng | Dùng sai mã biểu tượng (`kms` thay vì `key_management_service`) và thiếu thuộc tính `strokeColor=#ffffff` | Đổi sang mã `mxgraph.aws4.key_management_service` và luôn kiểm tra trực quan tệp PNG sau khi xuất. |
| 1 | Lệnh `git push` báo lỗi 403 trên máy cá nhân | Windows Credential Manager lưu sẵn tài khoản GitHub cũ | Xóa thông tin xác thực cũ và cấu hình đúng tài khoản cho từng nhánh `hao` và `nguyen`. |
| 1 | Tải lên bằng khóa mặc định `aws/s3` vẫn vượt qua luật kiểm tra đầu tiên | Luật ban đầu chỉ kiểm tra tiêu đề `aws:kms`, chưa ràng buộc đúng ARN khóa CMK tự tạo | Bổ sung mệnh đề thứ hai `DenyWrongKmsKeyUploads` vào S3 Bucket Policy và kiểm chứng đạt 3/3 bằng `verify_week1_security.sh`. |
| 1 | Tập CSV có 22 dòng sai tháng và cột số nguyên chứa `NULL` biến thành `1.0` | Dữ liệu gốc TLC có bản ghi lệch tháng; pandas mặc định ép cột số nguyên có `NaN` sang `float64` | Lọc chặt trong phạm vi `2025-01`, ép kiểu `Int64` nullable và xử lý dấu phẩy trong `taxi_zone_lookup.csv`. |
| 2 | Stack `datalake-glue` rollback ngay lần triển khai đầu tiên | Khi bật `CRAWL_NEW_FOLDERS_ONLY`, AWS Glue bắt buộc cả `UpdateBehavior` và `DeleteBehavior` đặt là `LOG` | Sửa `week2-glue.yaml` đặt `LOG` cho cả hai thuộc tính và sửa cú pháp `Tags` của Glue Crawler sang dạng bản đồ key-value. |
| 2 | Athena chặn lệnh `CTAS` có `external_location` trỏ về `processed/` | Workgroup bật `EnforceWorkGroupConfiguration: true` để cưỡng chế giới hạn 1 GiB và `SSE-KMS` | Chuyển sang `CREATE EXTERNAL TABLE` trỏ `LOCATION` kết hợp `INSERT INTO`, vừa giữ nguyên lớp bảo mật vừa tránh rơi dữ liệu vào `athena-results/`. |
| 2 | Ghi `parquet.compression=UNCOMPRESSED` tạo tệp nhỏ bất thường (56,36 MiB) | Athena Engine v3 tự chuyển giá trị `UNCOMPRESSED` sang nén GZIP | Kiểm tra siêu dữ liệu tệp Parquet bằng `pyarrow` và sửa thuộc tính sang `NONE` để thu được đúng Parquet không nén (92,40 MiB). |
| 3 | Tải đồng thời hai ngày giữ lại dễ làm Lambda báo lỗi khi Crawler đang chạy | Glue Crawler chỉ cho phép một phiên chạy tại một thời điểm (`CrawlerRunningException`) | Bắt riêng `ClientError` mã `CrawlerRunningException` trong `lambda_trigger_crawler.py`, ghi log `INFO` và trả `already_running` giúp `Errors = 0`. |
| 3 | 4 trên 13 luật Glue Data Quality báo không đạt (điểm số 69%) | Dữ liệu gốc NYC Taxi có giao dịch hoàn cước âm (-900), thiếu `passenger_count` và 124 dòng `dropoff < pickup` | Đối chiếu khớp 100% với SQL `DQ_SUMMARY` trên Athena và giữ nguyên báo cáo trung thực thay vì nới ngưỡng. |
| 4 | Lệnh `rebuild_all.sh` trong `README.md` truyền thiếu tên bucket; bảng `parquet_uncompressed` thiếu 2 ngày giữ lại | Tham số `$1` của `rebuild_all.sh` là tên bucket; Tuần 3 chỉ nạp tăng trưởng cho bảng `snappy` | Cập nhật `README.md` truyền đủ tên bucket và region; tách riêng `sql/03a_week4_sync_uncompressed_31days.sql` đồng bộ đủ 31 ngày trước khi đo. |
| 4 | Learner Lab chặn kích hoạt Cost Allocation Tags và Resource Explorer báo `AccessDenied`; video quay thô dài 28 phút 22 giây | Tài khoản Learner Lab chịu giới hạn SCP; bản quay thô có nhiều đoạn chờ tải trang | Kiểm chứng thẻ Tag qua `aws resourcegroupstaggingapi get-resources` trên CloudShell; dùng `ffmpeg` cắt khoảng lặng, cân âm lượng -16 LUFS và tăng tốc 1,25x còn 9 phút 25 giây. |

### 7.2. Kết luận và hướng phát triển

Đồ án đã hoàn thành đầy đủ bốn mục tiêu đặt ra của Đề tài P620 trên môi trường thực tế AWS Academy Learner Lab. Hệ thống Data Lake không máy chủ vận hành ổn định từ khâu tiếp nhận CSV phân vùng ngày, kích hoạt Glue Crawler theo sự kiện qua Lambda, chuyển đổi Parquet và truy vấn phân tích trên Athena, kiểm soát chất lượng dữ liệu bằng Glue DQDL, giám sát tập trung trên CloudWatch cho đến tái dựng và dọn dẹp hoàn toàn bằng CloudFormation và tập lệnh tự động. Kết quả thực nghiệm khẳng định hiệu quả rõ rệt của kiến trúc lưu trữ cột và phân vùng ngày khi cắt giảm 78,86% dung lượng lưu trữ và trên 96% lượng dữ liệu quét, giữ tổng chi phí thực tế cả bốn tuần ở mức 0,77 USD và chứng minh toàn bộ tài nguyên đã xóa sạch không còn phát sinh phí.

Bên cạnh kết quả đạt được, hệ thống vẫn còn hai giới hạn xuất phát từ môi trường Learner Lab: toàn bộ dịch vụ phải dùng chung `LabRole` thay vì tách IAM Role riêng và chưa tích hợp được bảng điều khiển BI trực tiếp trên Amazon QuickSight. Trong hướng phát triển tiếp theo trên tài khoản AWS sản xuất, nhóm đề xuất áp dụng đầy đủ ma trận quyền tối thiểu tại Bảng 4.1 để tách ba vai trò IAM độc lập, bổ sung tầng dữ liệu sạch `curated/` nhằm tách riêng các bản ghi vi phạm luật DQDL (giá cước âm và sai logic thời gian), thiết lập cảnh báo SNS gửi email khi điểm chất lượng dữ liệu giảm dưới ngưỡng, và kết nối Amazon Athena với Amazon QuickSight để cập nhật báo cáo kinh doanh tự động theo ngày.

## 8. Đóng góp của nhóm và khai báo sử dụng AI

### 8.1. Phân công trách nhiệm và tổng hợp số giờ

Hai thành viên phân chia đồng đều giữa mảng hạ tầng, bảo mật, tự động hóa, giám sát, dọn dẹp và mảng dữ liệu, SQL, tối ưu hóa Parquet, kiểm tra chất lượng dữ liệu, báo cáo, đều trực tiếp thao tác trên tài khoản AWS Learner Lab với thời lượng đạt chuẩn tối thiểu 8,0 giờ mỗi tuần (tổng cộng 67,5 giờ trên mức yêu cầu 64,0 giờ). Chi tiết đóng góp được ghi nhận trong Bảng 8.1.

Bảng 8.1. Phân công trách nhiệm và tổng hợp số giờ thực hiện trong 4 tuần

| Thành viên | Trách nhiệm chính xuyên suốt 4 tuần | Tuần 1 | Tuần 2 | Tuần 3 | Tuần 4 | Tổng 4 tuần | Chữ ký |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| Trịnh Văn Phú Hào (MSSV: 24110013) | Sơ đồ kiến trúc, CloudFormation IaC (3 stack), KMS CMK và S3 Bucket Policy, kiểm thử bảo mật, tải dữ liệu SSE-KMS, luồng S3 Event, Lambda, Glue Crawler, CloudWatch Dashboard/Alarm, đánh giá quyền tối thiểu, demo hạ tầng, Cost Explorer và dọn dẹp tài nguyên | 8,5h | 8,5h | 8,5h | 8,5h | 34,0h | Trịnh Văn Phú Hào |
| Lê Đàm Nguyên (MSSV: 24110040, Nhóm trưởng) | Tiền xử lý dữ liệu NYC Taxi theo ngày, chuyển đổi Parquet (DDL và INSERT INTO), viết 16 đến 17 câu SQL phân tích và tập lệnh benchmark Athena, thiết kế 13 luật Glue DQDL và SQL kiểm lỗi, vẽ biểu đồ Python, demo phân tích, tổng hợp báo cáo và đóng gói `P620_24110013_24110040` | 8,0h | 8,5h | 8,5h | 8,5h | 33,5h | Lê Đàm Nguyên |
| Tổng cộng nhóm | Yêu cầu tối thiểu: >= 8,0h mỗi tuần, >= 32,0h mỗi sinh viên và >= 64,0h toàn nhóm | 16,5h | 17,0h | 17,0h | 17,0h | 67,5h | |

### 8.2. Khai báo sử dụng công cụ AI hỗ trợ

Nhóm sử dụng công cụ Gemini để tra cứu tài liệu, tạo khung mẫu cấu hình và hỗ trợ gỡ lỗi kỹ thuật; toàn bộ mã nguồn, cấu hình và kết quả đều được hai thành viên tự kiểm chứng và chạy thực tế trên tài khoản Learner Lab `0567-4580-1691`. Bảng 8.2 tổng hợp đầy đủ ba vế khai báo (nội dung đã hỏi, kết quả công cụ tạo ra và phần sinh viên kiểm tra, chỉnh sửa) cho cả bốn tuần, đồng bộ với `docs/WORKLOG_WEEK4.md` và `docs/AI_USAGE_DECLARATION.md`.

Bảng 8.2. Khai báo chi tiết quá trình sử dụng công cụ AI hỗ trợ

| Tuần và hạng mục | Công cụ | Nội dung đã hỏi (PROMPT) | Kết quả tạo ra (AI TẠO RA) | Cách kiểm tra và chỉnh sửa (SV ĐÃ SỬA) |
| :--- | :--- | :--- | :--- | :--- |
| Tuần 1: Sơ đồ kiến trúc, `week1-foundation.yaml`, `verify_week1_security.sh`, `prepare_nyc_taxi_data.py` | Gemini | Nhờ gợi ý bố cục luồng S3, Lambda, Glue, Athena trên `draw.io`, mẫu CloudFormation tạo KMS CMK dùng `LabRole`, S3 Bucket Policy chặn tải lên không mã hóa, Athena Workgroup 1 GiB và tập lệnh Python tách file Parquet NYC Taxi ra CSV theo ngày. | Khung tệp `.drawio`, mẫu `week1-foundation.yaml`, tập lệnh kiểm thử bảo mật và tập lệnh tách dữ liệu ban đầu. | Sửa mã biểu tượng KMS (`key_management_service`) trên `draw.io`; bổ sung luật `DenyWrongKmsKeyUploads` chặn khóa `aws/s3`; lọc 22 dòng lệch tháng, ép kiểu `Int64` nullable và xử lý dấu phẩy tệp `zones`; triển khai thật trên `us-east-1` và chạy đạt 3/3 bài kiểm thử bảo mật (`c8d4757`, `00ca878`, `1c52d15`). |
| Tuần 2: `week2-glue.yaml`, `upload_week2_raw.sh`, `00_ctas_parquet.sql`, `01_analytics_queries.sql`, `benchmark_athena_week2.py` | Gemini | Nhờ viết mẫu CloudFormation Glue Database và Crawler (`LabRole`, `CRAWL_NEW_FOLDERS_ONLY`), tập lệnh tải lên kèm KMS, bộ SQL chuyển đổi Parquet (`NONE`/`SNAPPY`), 16 truy vấn phân tích và tập lệnh `boto3` đo `Data scanned` và `Billed`. | Mẫu `week2-glue.yaml`, tập lệnh tải lên, đo hiệu năng và bộ câu SQL `CTAS` cùng truy vấn phân tích ban đầu. | Tự phát hiện lỗi rollback và sửa `UpdateBehavior: LOG`, sửa cú pháp `Tags` của Glue Crawler; đổi `CTAS` sang `CREATE EXTERNAL TABLE` kết hợp `INSERT INTO` do Workgroup cưỡng chế; kiểm tra codec bằng `pyarrow` và sửa `UNCOMPRESSED` thành `NONE`; chạy thực tế đạt 16/16 câu trên AWS (3.208.359 dòng; `2589181`, `04b868d`). |
| Tuần 3: `week3-automation.yaml`, `lambda_trigger_crawler.py`, `02_week3_incremental_and_dq.sql`, `dqdl_trips_ruleset.dqdl`, `generate_cost_comparison_md.py` | Gemini | Nhờ viết mẫu CloudFormation Lambda kích hoạt Glue Crawler, CloudWatch Alarm và Dashboard chứa bảng chi phí CSV và Parquet, SQL nạp tăng trưởng 2 ngày giữ lại và bộ 13 luật DQDL. | Mẫu `week3-automation.yaml`, mã Lambda, tập lệnh `rebuild_all.sh`, câu SQL tăng trưởng, bộ luật DQDL và khung báo cáo Tuần 3. | Sửa đường dẫn mặc định `incremental_staging`; triển khai thực tế và xác nhận Lambda bắt `CrawlerRunningException` (`Errors = 0`); kiểm chứng `INSERT INTO` khớp 3.475.204 dòng trên 31 ngày; chạy DQDL đạt 69% và giữ nguyên kết quả lỗi thật; kiểm chứng lại tổng chi phí 0,002735 USD và đối chiếu Cost Explorer 0,60 USD (`69c976f`, `381825e`, `18cee2a`, `1aebb52`). |
| Tuần 4 (Hào, 24110013): `cleanup_all.sh`, sơ đồ kiến trúc, đánh giá quyền tối thiểu, video `ffmpeg`, kiểm tra thẻ và dọn dẹp | Gemini | Nhờ rà soát kho mã nguồn theo yêu cầu P620, chỉnh nhãn sơ đồ kiến trúc, lập bảng đánh giá quyền tối thiểu cho `LabRole`, viết `cleanup_all.sh`, kịch bản demo hạ tầng, lệnh `ffmpeg` ghép video dưới 10 phút, lệnh kiểm tra thẻ và KMS `PendingDeletion` trên CloudShell, cùng rà soát chuẩn học thuật báo cáo. | Tập lệnh `cleanup_all.sh`, bảng đánh giá quyền tối thiểu, gợi ý sửa tham số `rebuild_all.sh` và 4 nhãn `draw.io`, kịch bản hạ tầng, lệnh `ffmpeg` (1,25x, -16 LUFS), lệnh đối chứng dọn dẹp và danh sách kiểm tra chuẩn báo cáo. | Ép chuẩn LF cho `cleanup_all.sh`, đối chiếu bảng quyền tối thiểu với YAML thật, tự xuất PNG từ `draw.io` (26/12, `6b953bc`); quay trực tiếp phần hạ tầng (27/12, 4 phút 58 giây); hậu kỳ kiểm tra video (9 phút 25 giây, 39,98 MiB), chụp Cost Explorer (01/12/2026 đến 28/12/2026, 0,77 USD) và kiểm tra thẻ (28/12, `0c70949`); chạy `cleanup_all.sh` xóa sạch 3 stack, S3 và đưa KMS sang `Pending deletion`, chụp đủ 6 ảnh và nhấn End Lab (29/12, `1916106`, `b1daab6`, `033d5c7`); hoàn thiện bản nộp khoa học DOCX/PDF và hợp nhất nhánh `develop` sang `main` (30/12, `8089944`, `d82e265`). |
| Tuần 4 (Nguyên, 24110040): `03a/03_week4_*.sql`, `generate_week4_charts.py`, demo phân tích, xuất DOCX/PDF và đóng gói | Gemini | Nhờ viết bộ SQL kiểm thử 31 ngày tương thích `benchmark_athena_week2.py`, tập lệnh vẽ 3 biểu đồ `matplotlib`, kịch bản demo phần dữ liệu và DQDL, khung báo cáo 9 mục, tập lệnh xuất DOCX/PDF chuẩn 15 đến 30 trang và đối chiếu gói nộp. | Tệp `03a_week4_sync_uncompressed_31days.sql`, `03_week4_e2e_31days.sql` (17 câu), `generate_week4_charts.py`, kịch bản demo 4 phút 26 giây, khung báo cáo, tập lệnh xuất DOCX/PDF và bảng đối chiếu 8 hạng mục nộp. | Kiểm chứng bộ tách truy vấn đọc đủ 17/17 câu, sửa lỗi chồng nhãn ngày 01-30 và 01-31, tăng hiển thị chi phí lên 6 chữ số thập phân (26/12, `453d383`); chạy đồng bộ `03a` và quay trực tiếp phần phân tích (27/12, 4 phút 26 giây); chạy đối chiếu `Q11` (3.475.204 dòng trên 31 ngày), đo S3 `processed/` (74,3 MB và 99,1 MB), benchmark 17/17 câu (0,004612 USD) và xuất 3 biểu đồ 300 DPI (28/12, `4126edf`); tích hợp 6 ảnh dọn dẹp và xuất `FINAL_REPORT.docx`/`.pdf` (29/12, `7ba6bef`); đồng kiểm bản hoàn thiện (0 secret, 0 placeholder) và chốt gói nộp `P620_24110013_24110040` (30/12). |

Chúng tôi cam đoan dự án này do chính nhóm triển khai và kiểm chứng trên tài khoản AWS Academy Learner Lab (`0567-4580-1691`). Mọi phần có sự hỗ trợ của công cụ AI và nguồn tài liệu tham khảo đều đã được khai báo trung thực ở trên; cả hai thành viên hiểu rõ và có thể giải thích toàn bộ mã nguồn, cấu hình cũng như số liệu trong báo cáo.

## 9. Tài liệu tham khảo

1. Amazon Web Services, "Amazon S3 User Guide: Protecting data with server-side encryption (SSE-KMS) and S3 Bucket Keys," AWS Documentation. https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html
2. Amazon Web Services, "AWS Glue Developer Guide: Defining Crawlers and Incremental Crawls (CRAWL_NEW_FOLDERS_ONLY)," AWS Documentation. https://docs.aws.amazon.com/glue/latest/dg/add-crawler.html
3. Amazon Web Services, "AWS Glue Developer Guide: AWS Glue Data Quality and DQDL Reference," AWS Documentation. https://docs.aws.amazon.com/glue/latest/dg/dqdl.html
4. Amazon Web Services, "Amazon Athena User Guide: Top 10 Performance Tuning Tips and Workgroup Configuration," AWS Documentation. https://docs.aws.amazon.com/athena/latest/ug/performance-tuning.html
5. Amazon Web Services, "Amazon Athena Pricing," AWS. https://aws.amazon.com/athena/pricing/
6. Amazon Web Services, "AWS Lambda Developer Guide: Using AWS Lambda with Amazon S3," AWS Documentation. https://docs.aws.amazon.com/lambda/latest/dg/with-s3.html
7. Amazon Web Services, "AWS CloudFormation User Guide: Resource and Property Reference," AWS Documentation. https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/template-reference.html
8. NYC Taxi and Limousine Commission (TLC), "TLC Trip Record Data (Yellow Taxi 2025-01 and Taxi Zone Lookup)," New York City Government. https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
9. ThS. Huỳnh Xuân Phụng, "AWS Hands-On Project: Student Guide and Evaluation Rubric (261CLCO332779_04UTExMC)," Trường Đại học Công nghệ Kỹ thuật TP. Hồ Chí Minh (HCM-UTE), Học kỳ 1 năm học 2026 đến 2027.
