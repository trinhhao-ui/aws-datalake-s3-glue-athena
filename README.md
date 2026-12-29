# Data Lake trên Amazon S3, AWS Glue và Amazon Athena

- **Đề tài:** `P620` – Data Lake on S3 with AWS Glue Crawler and Amazon Athena
- **Môn học:** Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 (2026 – 2027)
- **Giảng viên hướng dẫn:** ThS. Huỳnh Xuân Phụng
- **Nhóm thực hiện:**
  - Sinh viên 1: Trịnh Văn Phú Hào – MSSV: `24110013`
  - Sinh viên 2: Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)
- **Thời gian thực hiện:** `08/12/2026 – 01/01/2027` (Tuần 1: `08/12 – 11/12` · Tuần 2: `12/12 – 18/12` · Tuần 3: `19/12 – 25/12` · Tuần 4: `26/12 – 01/01`)
- **GitHub Repo:** https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena
- **Lịch sử commit (`main`):** https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/commits/main/

---

## 1. Kiến trúc hệ thống & Dịch vụ AWS lựa chọn

![Sơ đồ kiến trúc v1](https://raw.githubusercontent.com/trinhhao-ui/aws-datalake-s3-glue-athena/main/docs/architecture_diagram.png)

Đề tài xây dựng Data Lake phân vùng theo ngày trên **AWS Academy Learner Lab** (`Account ID: 0567-4580-1691`, region `us-east-1`, dùng `LabRole` có sẵn, tổng dữ liệu dưới `5 GB`). Toàn bộ dữ liệu nằm trên một S3 bucket (`datalake-nyc-taxi-24110013-us-east-1`) chia làm 3 vùng: `raw/` lưu dữ liệu CSV gốc, `processed/` lưu dữ liệu Parquet tối ưu truy vấn, và `athena-results/` lưu kết quả chạy SQL.

### 1.1. Diễn giải luồng hoạt động trên sơ đồ (`(1)` – `(9)`)

1. **`(1)` Nạp dữ liệu vào S3 Raw Zone:** Dữ liệu chuyến xe NYC Yellow Taxi tháng `01/2025` đã tách theo ngày được đẩy qua HTTPS kèm mã hóa `SSE-KMS` vào `raw/trips/dt=YYYY-MM-DD/trips.csv` (`29` ngày đầu nạp trước, `2` ngày cuối giữ ở `Incremental Staging` để Tuần 3 test nạp tăng thêm), cùng bảng tra cứu vùng `raw/zones/taxi_zone_lookup.csv`.
2. **`(2)` Bắt sự kiện file mới trên S3:** Khi có file `.csv` của ngày mới ghi vào `raw/trips/`, S3 phát sự kiện `s3:ObjectCreated:*` sang hàm AWS Lambda.
3. **`(3)` Kích hoạt Crawler qua Lambda:** Vì S3 Event Notification không gọi trực tiếp được Glue Crawler, hàm Lambda (`Python 3.11`, chạy bằng `LabRole`) nhận sự kiện và gọi `glue:StartCrawler` (có xử lý bỏ qua nếu Crawler đang chạy dở).
4. **`(4)` Quét tách riêng 2 nhánh dữ liệu:** AWS Glue Crawler quét 2 S3 target riêng biệt là `raw/trips/` và `raw/zones/` (nếu trỏ chung vào `raw/` thì Crawler sẽ gộp nhầm 2 file khác cấu trúc cột thành một bảng lỗi). Chế độ `CRAWL_NEW_FOLDERS_ONLY` giúp những lần chạy sau chỉ quét thêm thư mục `dt=...` mới.
5. **`(5)` Cập nhật Glue Data Catalog:** Crawler ghi hoặc cập nhật schema bảng cùng danh sách phân vùng ngày (`dt`) vào Glue Data Catalog.
6. **`(6)` Kiểm tra chất lượng dữ liệu (Data Quality):** AWS Glue Data Quality chạy bộ luật DQDL trên bảng trong Catalog (kiểm tra dòng rỗng, giá cước âm, quãng đường ≤ 0, thời gian trả khách nhỏ hơn đón khách…), đối chiếu thêm bằng các câu SQL kiểm lỗi trên Athena.
7. **`(7)` Đọc metadata vào Athena:** Amazon Athena Workgroup (`datalake-analytics-wg`, Engine v3) đọc cấu trúc bảng và vị trí phân vùng trực tiếp từ Glue Data Catalog.
8. **`(8)` Chuyển đổi Parquet & truy vấn theo phân vùng:** Athena chạy lệnh `CTAS` / `INSERT INTO` chuyển dữ liệu từ CSV ở `raw/` sang 2 bảng Parquet ở `processed/parquet_uncompressed/` và `processed/parquet_snappy/` để so sánh dung lượng lưu trữ và lượng dữ liệu quét; kết quả mỗi câu query đều tự động ghi mã hóa `SSE-KMS` về `athena-results/`.
9. **`(9)` Phân tích kết quả & vẽ biểu đồ chi phí:** Kết quả của bộ `10+` câu SQL phân tích và thống kê `Data scanned` (CSV so với Parquet không nén và Parquet Snappy, có xét mức tính tối thiểu `10 MB/query` của Athena) được xuất về máy vẽ biểu đồ so sánh bằng Python (`pandas`, `matplotlib`).

### 1.2. Danh sách dịch vụ AWS & lý do lựa chọn

| Dịch vụ AWS | Vai trò trong hệ thống | Lý do lựa chọn |
| :--- | :--- | :--- |
| **Amazon S3** | Lưu dữ liệu gốc ở `raw/`, dữ liệu Parquet ở `processed/` và kết quả query ở `athena-results/` | Chi phí lưu trữ rẻ, tích hợp sẵn S3 Event Notification và S3 Bucket Key |
| **AWS KMS (CMK)** | Quản lý khóa mã hóa tự tạo (`alias/datalake-s3-kms`) cho S3 bucket và kết quả Athena | Đáp ứng yêu cầu mã hóa SSE-KMS bằng CMK và giới hạn quyền dùng khóa cho `LabRole` |
| **AWS Glue Crawler & Data Catalog** | Quét schema và phân vùng ngày từ 2 đường dẫn riêng `raw/trips/` và `raw/zones/` | Tự nhận diện bảng không cần khai báo tay; bật `CRAWL_NEW_FOLDERS_ONLY` để chỉ quét ngày mới |
| **AWS Glue Data Quality** | Chạy bộ luật DQDL kiểm tra lỗi dữ liệu trên bảng trong Glue Catalog | Đáp ứng yêu cầu Data Quality của đề bài, kết hợp SQL Audit trên Athena để đối chiếu |
| **AWS Lambda (Python 3.11)** | Nhận sự kiện S3 khi có file CSV mới ở `raw/trips/` và gọi lệnh chạy Glue Crawler | S3 Event không gọi thẳng được Glue Crawler nên cần Lambda làm trung gian bằng `LabRole` |
| **Amazon Athena (Engine v3)** | Chuyển dữ liệu sang Parquet (`CTAS` / `INSERT INTO`), chạy 10+ câu SQL và đo dung lượng quét | Truy vấn trực tiếp trên S3 không cần dựng server; khóa được giới hạn `1 GB`/query trong Workgroup |
| **Amazon CloudWatch** | Lưu log của Lambda, Glue, metric của Athena và đặt Alarm cảnh báo lỗi | Giúp theo dõi luồng chạy tự động và phát hiện lỗi kịp thời khi chạy |
| **AWS CloudFormation** | Khai báo hạ tầng bằng file YAML kèm sẵn 2 tag `Project` và `Owner` | Dựng lại hoặc xóa sạch tài nguyên nhanh sau mỗi buổi lab, tránh sót tài nguyên tốn phí |

### 1.3. Cân nhắc Tính sẵn sàng, Bảo mật, Chi phí & Giới hạn Learner Lab

- **Tính sẵn sàng & độ bền dữ liệu:** Dữ liệu đặt trên S3 Standard tại `us-east-1` được AWS tự động sao lưu qua tối thiểu 3 Availability Zones (độ bền thiết kế `99.999999999%`). Các khâu xử lý (Lambda, Glue, Athena) đều là dịch vụ Serverless đa AZ tự chịu lỗi phần cứng; nhờ vậy hệ thống không cần dựng VPC, NAT Gateway hay mở máy ảo EC2/EMR, vừa tránh chạm trần `9 EC2 instance` / `32 vCPU` của Learner Lab vừa không lo quên tắt server.
- **Bảo mật & tuân thủ quy định Lab:**
  - *Quyền truy cập (IAM):* Không tạo IAM User/Role mới theo đúng quy định Lab; mọi dịch vụ đều dùng `LabRole` có sẵn.
  - *Mã hóa khóa riêng (KMS CMK):* Tạo khóa `alias/datalake-s3-kms` với Key Policy chỉ cấp quyền quản trị khóa cho `root` của tài khoản và mở đúng 5 quyền mã hóa/giải mã (`kms:Encrypt`, `kms:Decrypt`, `kms:ReEncrypt*`, `kms:GenerateDataKey*`, `kms:DescribeKey`) cho `LabRole`. Khóa đặt `PendingWindowInDays: 7` (và không bật xoay khóa chu kỳ năm do môi trường Lab chỉ chạy trong 4 tuần).
  - *Khóa chặt S3 Bucket:* Bật đầy đủ 4 mục `Block Public Access`, bật `BucketOwnerEnforced` (vô hiệu hóa ACL cũ), và gắn 3 luật `Deny` tường minh trong Bucket Policy: `DenyUnencryptedObjectUploads` (từ chối `PutObject` không khai báo `aws:kms`), `DenyWrongKmsKeyUploads` (từ chối dùng khóa `aws/s3` mặc định hoặc sai ARN CMK của nhóm), và `DenyInsecureTransport` (chặn mọi truy cập qua HTTP không mã hóa).
- **Ước tính chi phí & bảo vệ ngân sách `$50` của Learner Lab:**
  - *AWS KMS:* `$1.00/tháng` (`~$0.033/ngày`) cho 1 CMK; bật `S3 Bucket Key` trên S3 giúp giảm tới ~99% số lệnh gọi API sang KMS khi đọc/ghi hàng loạt file dữ liệu.
  - *Amazon S3:* Tổng dữ liệu CSV `351.46 MiB` cộng thêm hai bản Parquet ở Tuần 2 vẫn dưới `500 MiB` (`< 5 GB`), phí lưu trữ S3 Standard chưa tới `$0.01/tháng`. Bucket có sẵn 2 rule Lifecycle: tự xóa file kết quả tạm trong `athena-results/` sau `14 ngày` và tự hủy các phiên multipart upload treo sau `1 ngày`.
  - *Amazon Athena:* Đơn giá `$5.00/TB` dữ liệu quét (mức tính tối thiểu `10 MB/query`). Workgroup `datalake-analytics-wg` bật `EnforceWorkGroupConfiguration: true` và khóa trần `Data scanned limit = 1 GB`/query, nên lỡ chạy câu lệnh quét toàn bảng cũng chỉ tốn tối đa `~$0.005`/query.
  - *AWS Glue, Lambda & Biểu đồ:* Glue (`$0.44/DPU-giờ`, giới hạn Lab ≤ 10 worker, concurrency 1) bật `CRAWL_NEW_FOLDERS_ONLY` để rút ngắn thời gian chạy các lần sau; Lambda (giới hạn Lab ≤ 10 thực thi đồng thời) chỉ chạy vài giây mỗi sự kiện nên chi phí gần như `$0`. Do Learner Lab chặn quyền đăng ký Amazon QuickSight nên ở Tuần 4 nhóm vẽ biểu đồ từ kết quả Athena bằng Python local, không tốn thêm phí dịch vụ BI.

### 1.4. Kế hoạch gắn thẻ tài nguyên (Tagging)

Mọi tài nguyên tạo trong dự án (CloudFormation Stack, KMS CMK, S3 Bucket, Athena Workgroup, Glue, Lambda) đều gắn thống nhất 2 thẻ sau để nhóm theo dõi và lọc chi phí trên Cost Explorer:

| Key | Value | Mục đích |
| :--- | :--- | :--- |
| `Project` | `DataLake-S3-Glue-Athena` | Phân loại toàn bộ tài nguyên thuộc đề tài |
| `Owner` | `24110013-24110040` | Ghi nhận 2 thành viên phụ trách |

---

## 2. Cấu trúc thư mục (Tuần 1)

Repo chia 4 nhánh làm việc: `main`, `develop`, `hao`, `nguyen` (thành viên push lên nhánh riêng, tạo Pull Request vào `develop`, kiểm tra xong mới merge lên `main`).

```text
aws-datalake-s3-glue-athena/
├── .gitignore                        # Chặn đẩy nhầm key (.pem/.ppk), .aws/ và file dữ liệu lớn
├── README.md                         # Tài liệu tổng hợp Tuần 1 (kiến trúc, hướng dẫn, minh chứng, worklog, AI)
├── requirements.txt                  # Thư viện Python cho script cắt dữ liệu
├── docs/
│   ├── architecture_diagram.drawio   # File gốc sơ đồ kiến trúc v1 trên draw.io
│   ├── architecture_diagram.png      # Ảnh PNG sơ đồ kiến trúc v1
│   ├── WORKLOG_WEEK1.md              # Bản tách Nhật ký công việc Tuần 1 (Phụ lục A)
│   └── AI_USAGE_DECLARATION.md       # Bản tách Khai báo sử dụng AI (Phụ lục B)
├── infrastructure/
│   └── week1-foundation.yaml         # CloudFormation tạo KMS CMK, S3, Bucket Policy, Athena WG
├── scripts/
│   ├── prepare_nyc_taxi_data.py      # Tách file Parquet NYC Taxi ra CSV theo ngày + 2 ngày giữ lại
│   └── verify_week1_security.sh      # Script test 3 trường hợp upload S3/KMS trên CloudShell
└── evidence/
    └── week1/                        # 9 ảnh chụp màn hình AWS + file thống kê & log cắt dữ liệu
```

---

## 3. Hướng dẫn triển khai, kiểm thử & dọn dẹp (Tuần 1)

### 3.1. Triển khai hạ tầng trên AWS CloudShell

Mở AWS CloudShell tại region `us-east-1`, kiểm tra tài khoản Lab và kéo mã nguồn về:

```bash
aws sts get-caller-identity
aws configure get region
git clone https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena.git
cd aws-datalake-s3-glue-athena
```

Chạy lệnh tạo stack CloudFormation (nếu trùng tên bucket trên S3 thì đổi lại tham số `BucketName`):

```bash
aws cloudformation deploy \
  --region us-east-1 \
  --stack-name datalake-foundation \
  --template-file infrastructure/week1-foundation.yaml \
  --parameter-overrides \
    ProjectName=DataLake-S3-Glue-Athena \
    OwnerName=24110013-24110040 \
    BucketName=datalake-nyc-taxi-24110013-us-east-1 \
  --tags \
    Project=DataLake-S3-Glue-Athena \
    Owner=24110013-24110040
```

### 3.2. Chạy test bảo mật S3 & KMS

Chạy script dưới đây trên CloudShell để kiểm tra: upload không mã hóa và upload bằng khóa `aws/s3` mặc định đều bị chặn `AccessDenied`; chỉ khi truyền đúng ARN khóa KMS CMK của nhóm mới upload thành công:

```bash
bash scripts/verify_week1_security.sh datalake-foundation us-east-1
```

*Lưu ý:* vì Bucket Policy xét header mã hóa ngay trên request `PutObject`, ở Tuần 2 khi dùng `aws s3 cp` hoặc `aws s3 sync` đẩy dữ liệu lên cần truyền kèm `--sse aws:kms --sse-kms-key-id <KmsKeyArnOut>`.

### 3.3. Tách dữ liệu NYC Taxi theo ngày (chạy trên máy cá nhân)

Tải 1 tháng dữ liệu Yellow Taxi (`yellow_tripdata_2025-01.parquet`) và `taxi_zone_lookup.csv` từ trang NYC TLC, cài thư viện rồi chạy script cắt thành từng thư mục ngày:

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux / macOS:      source .venv/bin/activate
pip install -r requirements.txt

python scripts/prepare_nyc_taxi_data.py \
  --input-parquet yellow_tripdata_2025-01.parquet \
  --zones-csv taxi_zone_lookup.csv \
  --output-dir data_local \
  --holdout-days 2
```

### 3.4. Xóa tài nguyên khi cần dọn dẹp

Phải xóa hết file bên trong S3 bucket trước rồi mới xóa CloudFormation stack (nếu bucket còn file thì S3 không cho xóa và báo `DELETE_FAILED`). Khi stack xóa xong, khóa KMS chuyển sang chờ hủy 7 ngày (`PendingDeletion`) và ngừng tính phí:

```bash
aws s3 rm s3://datalake-nyc-taxi-24110013-us-east-1 --recursive
aws cloudformation delete-stack --region us-east-1 --stack-name datalake-foundation
```

---

## 4. Kết quả triển khai & Minh chứng Tuần 1

- **Hạ tầng đã dựng trên AWS (`Account ID: 0567-4580-1691`, `us-east-1`):**
  - CloudFormation Stack `datalake-foundation` trạng thái `UPDATE_COMPLETE`, gắn đủ tag `Project = DataLake-S3-Glue-Athena` và `Owner = 24110013-24110040`.
  - Khóa KMS CMK `alias/datalake-s3-kms` (`b153dc04-e8c3-47af-a7f3-4e533124da04`) cấp quyền mã hóa/giải mã cho `LabRole`.
  - S3 bucket `datalake-nyc-taxi-24110013-us-east-1` bật chặn Public Access, `BucketOwnerEnforced`, mã hóa mặc định `SSE-KMS` kèm `Bucket Key`, tự xóa kết quả tạm ở `athena-results/` sau 14 ngày và gắn 3 luật `Deny` trong Bucket Policy.
  - Athena Workgroup `datalake-analytics-wg` (Engine v3), khóa giới hạn quét `1 GB`/query, bắt buộc `SSE_KMS` cho kết quả và bật `Publish metrics to Amazon CloudWatch`.
  - Chạy `scripts/verify_week1_security.sh` trên CloudShell đạt 3/3 bài test (`AccessDenied` khi thiếu mã hóa hoặc dùng `aws/s3`; upload thành công khi dùng đúng CMK ARN với `BucketKey: True`).
- **Dữ liệu NYC Yellow Taxi tháng 01/2025 đã chuẩn bị local:**
  - Lọc từ `3,475,226` dòng gốc giữ lại `3,475,204` dòng đúng tháng `01/2025` (bỏ `22` dòng lệch tháng), tách thành `29` ngày đầu (`dt=2025-01-01` đến `2025-01-29`) và `2` ngày cuối giữ lại (`2025-01-30`, `2025-01-31`) để Tuần 3 test tự động; tổng dung lượng CSV là **`351.46 MiB`** (`< 5 GB`).

### Danh sách ảnh chụp màn hình & log chạy thực tế (`evidence/week1/`)

| STT | File | Nội dung | Link trên GitHub |
| :---: | :--- | :--- | :--- |
| 01 | `cfn_stack.png` | Stack `datalake-foundation` trạng thái `UPDATE_COMPLETE` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/cfn_stack.png |
| 02 | `cfn_tags.png` | Tag `Project = DataLake-S3-Glue-Athena`, `Owner = 24110013-24110040` trên Stack | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/cfn_tags.png |
| 03 | `iam_labrole.png` | IAM `LabRole` (`ARN`, `Instance profile ARN`) trên tài khoản Lab (`0567-4580-1691`) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/iam_labrole.png |
| 04 | `kms_key.png` | Khóa KMS `alias/datalake-s3-kms` và Key Policy | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/kms_key.png |
| 05 | `s3_tags.png` | Thẻ Tag `Project` và `Owner` (`24110013-24110040`) trên S3 Bucket | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/s3_tags.png |
| 06 | `s3_encryption.png` | Cấu hình S3 Default Encryption `SSE-KMS` + `Bucket Key` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/s3_encryption.png |
| 07 | `s3_permissions.png` | S3 Block Public Access và Bucket Policy | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/s3_permissions.png |
| 08 | `athena_wg.png` | Athena Workgroup `datalake-analytics-wg` (`Athena v3`, `SSE_KMS`, `Data scanned limit: 1 GB`) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/athena_wg.png |
| 09 | `security_probe.png` | Màn hình CloudShell chạy pass 3 bài test bảo mật S3/KMS | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/security_probe.png |
| 10 | `dataset_manifest.json` | File thống kê `3,475,204` dòng, `29 + 2` ngày (`351.46 MiB`) | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/dataset_manifest.json |
| 11 | `dataset_prep_log.txt` | Log chạy `prepare_nyc_taxi_data.py` | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week1/dataset_prep_log.txt |

**Các file mã nguồn & thiết kế chính:**
- Sơ đồ kiến trúc v1: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/docs/architecture_diagram.png | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/docs/architecture_diagram.drawio
- CloudFormation Tuần 1: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/infrastructure/week1-foundation.yaml
- Script test bảo mật & tách dữ liệu: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/verify_week1_security.sh | https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/scripts/prepare_nyc_taxi_data.py

---

## 5. Nhật ký Công việc Tuần 1 (Phụ lục A)

**Tuần:** 1 (từ ngày 08/12/2026 đến 11/12/2026)  
**Sinh viên:** Trịnh Văn Phú Hào – MSSV: `24110013`

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 08/12 | Xem giới hạn của Learner Lab, vẽ sơ đồ kiến trúc v1 trên draw.io | 3.0 | S3, Glue Crawler, Athena, KMS, Lambda, CloudWatch | `docs/architecture_diagram.drawio`; `docs/architecture_diagram.png` | Ô KMS trên draw.io chỉ hiện khung đỏ trống do sai mã icon, đã sửa từ `kms` sang `key_management_service` và thêm `strokeColor=#ffffff` |
| 09/12 | Tạo repo GitHub, viết `week1-foundation.yaml`, `verify_week1_security.sh`, `README.md`, `.gitignore`; tạo 4 nhánh `main`, `develop`, `hao`, `nguyen` | 2.5 | CloudFormation, KMS, S3 Bucket Policy, Athena Workgroup | `infrastructure/week1-foundation.yaml`; `scripts/verify_week1_security.sh`; commit `c8d4757` | Push Git bị lỗi 403 vì máy còn lưu tài khoản GitHub cũ nên đã xóa trong Windows Credential Manager; bổ sung thêm rule `DenyWrongKmsKeyUploads` để chặn upload bằng khóa `aws/s3` mặc định |
| 10/12 | Mở Learner Lab (`us-east-1`), deploy stack `datalake-foundation`, chạy `verify_week1_security.sh` kiểm tra 3 trường hợp upload và chụp 9 ảnh full màn hình | 3.0 | IAM (`LabRole`), CloudFormation, S3, KMS, Athena | `evidence/week1/*.png` (9 ảnh) | Lần deploy đầu chỉ ghi `Owner=24110013` nên đã chạy cập nhật lại stack với `Owner=24110013-24110040` cho đủ cả hai thành viên |
| **Tổng cộng** | | **8.5** | | | |

**Tuần:** 1 (từ ngày 08/12/2026 đến 11/12/2026)  
**Sinh viên:** Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 08/12 | Xem các cột của bộ dữ liệu NYC Yellow Taxi, thống nhất cách chia thư mục ngày `dt=YYYY-MM-DD/` trên S3 và lưu ý mức tính phí tối thiểu 10 MB/query của Athena | 2.5 | S3, Glue Data Catalog, Athena | `docs/architecture_diagram.png`; `README.md` | Các cột mã số và số khách có ô trống (NULL) bị pandas ép sang số thực (`1.0`) và tên khu vực có dấu phẩy dễ làm lệch cột CSV, đã xử lý bằng cách ép kiểu `Int64` và thay dấu phẩy trong file zones |
| 09/12 | Tải `yellow_tripdata_2025-01.parquet` + `taxi_zone_lookup.csv`, chạy `prepare_nyc_taxi_data.py` tách ra 29 ngày đầu + 2 ngày cuối giữ lại (`351.46 MiB`) | 3.5 | Python local (`pandas`, `pyarrow`), dữ liệu cho S3 `raw/` | `scripts/prepare_nyc_taxi_data.py`; `requirements.txt`; `evidence/week1/dataset_manifest.json`; `evidence/week1/dataset_prep_log.txt` | File gốc có 22 dòng ghi nhầm sang tháng khác nên lọc giữ đúng `3,475,204` dòng của `2025-01`; đồng thời bỏ giới hạn phiên bản cũ trong `requirements.txt` để chạy được với `pandas 3.x` |
| 10/12 | Vào AWS Console (`us-east-1`) kiểm tra lại mã hóa S3, tag `Project`/`Owner` (`24110013-24110040`), giới hạn 1 GB trên Athena Workgroup, tổng hợp báo cáo rồi tắt Lab | 2.0 | AWS Console (`us-east-1`), S3, KMS, Athena, CloudFormation | `evidence/week1/cfn_tags.png`; `evidence/week1/athena_wg.png`; `README.md` | Kiểm tra thấy các tài nguyên đã nhận đủ tag và bấm End Lab ngay sau khi xong để tiết kiệm ngân sách Lab |
| **Tổng cộng** | | **8.0** | | | |

---

## 6. Bản khai báo Sử dụng AI & Phân công đóng góp (Phụ lục B)

| Phần công việc | Công cụ AI | Nội dung đã hỏi / Mục đích sử dụng | Cách kiểm tra và điều chỉnh kết quả |
| :--- | :--- | :--- | :--- |
| Sơ đồ kiến trúc (`docs/architecture_diagram.drawio`) | Gemini | Hỏi cách sắp xếp luồng S3 – Lambda – Glue – Athena và tạo khung file draw.io | Mở trên draw.io sửa lại lỗi mất icon KMS (`key_management_service` + `strokeColor=#ffffff`), kiểm tra lại tên dịch vụ cho đúng giới hạn Learner Lab rồi xuất ra PNG |
| File CloudFormation `week1-foundation.yaml` & `verify_week1_security.sh` | Gemini | Nhờ viết mẫu YAML tạo KMS key dùng `LabRole`, S3 Bucket Policy chặn upload không mã hóa và Athena Workgroup 1 GB | Tự đọc lại từng rule, thêm điều kiện chặn upload bằng khóa `aws/s3` mặc định (`DenyWrongKmsKeyUploads`), chạy deploy thật trên `us-east-1` và test đủ 3 trường hợp trên CloudShell |
| Script cắt dữ liệu (`scripts/prepare_nyc_taxi_data.py`) | Gemini | Nhờ viết script Python tách file Parquet NYC Taxi ra từng thư mục CSV theo ngày `dt=YYYY-MM-DD/` | Xóa đoạn code đếm lỗi chưa cần ở Tuần 1, ép kiểu `Int64` cho cột số nguyên có ô trống, xử lý dấu phẩy ở `taxi_zone_lookup.csv` và chạy thật trên dữ liệu tháng 01/2025 (`3,475,204` dòng, `351.46 MiB`) |
| Báo cáo Tuần 1 & `README.md` | Gemini | Nhờ gợi ý bố cục trình bày và lệnh mẫu cho `README.md` | Cắt gọn chỉ giữ các mục yêu cầu của Tuần 1, tự chạy lấy 9 ảnh màn hình AWS thật và điền số liệu thực tế của hai thành viên |

### Bảng phân công đóng góp của nhóm

| Sinh viên | Trách nhiệm chính | Tổng số giờ (4 tuần) | Chữ ký |
| :--- | :--- | :---: | :--- |
| Sinh viên 1: Trịnh Văn Phú Hào (`24110013`) | CloudFormation IaC, KMS CMK & S3 Bucket Policy, luồng S3 Event + Lambda + Glue Crawler, CloudWatch, kiểm tra quyền `LabRole`, Cost Explorer & xóa tài nguyên | **`34.0h`** *(Tuần 1: `8.5h`, Tuần 2: `8.5h`, Tuần 3: `8.5h`, Tuần 4: `8.5h`)* | *Trịnh Văn Phú Hào* |
| Sinh viên 2: Lê Đàm Nguyên (`24110040` – Nhóm trưởng) | Chuẩn bị dữ liệu NYC Taxi theo ngày, chuyển Parquet bằng Athena `DDL + INSERT INTO`, Glue Data Quality & SQL kiểm lỗi, 10+ câu SQL phân tích, đo chi phí, vẽ biểu đồ & đóng gói báo cáo | **`33.5h`** *(Tuần 1: `8.0h`, Tuần 2: `8.5h`, Tuần 3: `8.5h`, Tuần 4: `8.5h`)* | *Lê Đàm Nguyên* |
| **Tổng cộng nhóm** | *(Yêu cầu tối thiểu: `≥ 32.0h`/SV · `≥ 64.0h`/nhóm)* | **`67.5h`** | |

Chúng tôi xin cam đoan dự án này là sản phẩm do chính chúng tôi thực hiện trên tài khoản AWS Learner Lab của nhóm, và mọi sự hỗ trợ từ AI cũng như các nguồn tài liệu bên ngoài đều đã được khai báo đầy đủ ở trên.

---

## 7. Kế hoạch & Phân công Tuần 2

1. Upload `29` ngày dữ liệu CSV (`dt=2025-01-01` tới `2025-01-29`) và `taxi_zone_lookup.csv` lên S3 `raw/` kèm khóa KMS CMK.
2. Tạo Glue Database và Glue Crawler (`LabRole`, trỏ 2 đường dẫn `raw/trips/` và `raw/zones/`, bật `CRAWL_NEW_FOLDERS_ONLY`) để lấy bảng vào Glue Catalog.
3. Dùng Athena `CTAS` chuyển dữ liệu sang 2 bảng Parquet ở `processed/` (không nén và nén Snappy), viết và chạy thử 10+ câu SQL phân tích.

| Thành viên | Nhiệm vụ chính Tuần 2 | Sản phẩm & Minh chứng dự kiến |
| :--- | :--- | :--- |
| **Trịnh Văn Phú Hào** (`24110013`) | Upload 29 ngày CSV (`raw/trips/`) và `taxi_zone_lookup.csv` (`raw/zones/`) lên S3 kèm KMS CMK ARN; tạo Glue Database và Glue Crawler (`LabRole`, 2 targets, `CRAWL_NEW_FOLDERS_ONLY`) chạy cập nhật Glue Data Catalog; viết IaC/script cho phần Glue | Dữ liệu `raw/` trên S3, bảng trong Glue Catalog, ảnh chụp vào `evidence/week2/`, commit trên nhánh `hao` |
| **Lê Đàm Nguyên** (`24110040` – Nhóm trưởng) | Chạy Athena `CTAS` (Engine v3) tạo 2 bảng Parquet ở `processed/` (không nén & nén Snappy); viết và chạy thử bộ `10+` câu SQL phân tích (`JOIN`, `CTE`, Window Functions, Partition Pruning) lưu vào `sql/`; tổng hợp Worklog Tuần 2 | 2 bảng Parquet trong `processed/`, thư mục `sql/` có 10+ truy vấn chạy thành công, ảnh chụp Athena vào `evidence/week2/`, commit trên nhánh `nguyen` |


---

## 8. Báo cáo Tuần 2 (`12/12/2026 – 18/12/2026`) & Kế hoạch Tuần 3

- **Số giờ thực tế Tuần 2:** Trịnh Văn Phú Hào (`24110013`): **`8.5` giờ** · Lê Đàm Nguyên (`24110040`): **`8.5` giờ**
- **Báo cáo chi tiết Tuần 2:** [`docs/REPORT_WEEK2.md`](docs/REPORT_WEEK2.md)
- **Nhật ký công việc Tuần 2 (Phụ lục A):** [`docs/WORKLOG_WEEK2.md`](docs/WORKLOG_WEEK2.md)
- **Khai báo sử dụng AI (Phụ lục B – cập nhật đến Tuần 2):** [`docs/AI_USAGE_DECLARATION.md`](docs/AI_USAGE_DECLARATION.md)

### 8.1. Thành phần bổ sung ở Tuần 2

```text
├── docs/
│   ├── REPORT_WEEK2.md               # Báo cáo Tuần 2 & Kế hoạch triển khai Tuần 3
│   └── WORKLOG_WEEK2.md              # Bản tách Nhật ký công việc Tuần 2 (Phụ lục A)
├── infrastructure/
│   └── week2-glue.yaml               # CloudFormation tạo Glue Database & Crawler (2 targets, CRAWL_NEW_FOLDERS_ONLY)
├── scripts/
│   ├── upload_week2_raw.sh           # Upload 29 ngày CSV (raw/trips/) + zones lên S3 kèm KMS CMK
│   └── benchmark_athena_week2.py     # Chạy tự động 16 câu SQL & đo Data scanned / Billed / Time
├── sql/
│   ├── 00_ctas_parquet.sql           # Tạo 2 bảng Parquet (NONE & SNAPPY) và đối chiếu 3,208,359 dòng
│   └── 01_analytics_queries.sql      # 6 câu đối chứng CSV/Parquet + 10 câu SQL phân tích NYC Taxi
└── evidence/
    └── week2/                        # Ảnh chụp màn hình AWS Console & benchmark_results.csv Tuần 2
```

### 8.2. Quy trình triển khai Tuần 2

1. **Upload 29 ngày CSV (`dt=2025-01-01` → `2025-01-29`) & `taxi_zone_lookup.csv` kèm KMS CMK:**
   ```bash
   bash scripts/upload_week2_raw.sh datalake-foundation us-east-1 data_local/raw
   ```
2. **Deploy Glue Database & Crawler (`LabRole`, 2 S3 targets tách riêng) và chạy Crawler:**
   ```bash
   aws cloudformation deploy \
     --region us-east-1 \
     --stack-name datalake-glue \
     --template-file infrastructure/week2-glue.yaml \
     --tags Project=DataLake-S3-Glue-Athena Owner=24110013-24110040
   aws glue start-crawler --region us-east-1 --name nyc-taxi-raw-crawler
   ```
3. **Chuyển đổi Parquet (`DDL + INSERT INTO`) & chạy benchmark `10+` câu SQL:** Chạy [`sql/00_ctas_parquet.sql`](sql/00_ctas_parquet.sql) trên Athena Workgroup `datalake-analytics-wg`, sau đó chạy [`scripts/benchmark_athena_week2.py`](scripts/benchmark_athena_week2.py) để xuất bảng kết quả vào `evidence/week2/benchmark_results.csv` và tổng hợp trong [`docs/REPORT_WEEK2.md`](docs/REPORT_WEEK2.md).

### 8.3. Tóm tắt kết quả Tuần 2

| Hạng mục | Trạng thái | Kết quả thực tế |
| :--- | :---: | :--- |
| Upload 29 ngày CSV + `zones` lên S3 (`SSE-KMS`) | **Hoàn tất** | `30/30` file (`324.54 MiB`), xác nhận `SSE=aws:kms` + `BucketKey=True` |
| Glue Database `datalake_nyc_taxi_db` & Crawler `nyc-taxi-raw-crawler` | **Hoàn tất** | Stack `datalake-glue` `CREATE_COMPLETE`; Crawler chạy `42 s` (`0.121` DPU-hours) tạo `trips` (`29` partitions) & `zones` |
| Bảng Parquet `NONE` (`92.40 MiB`) & `SNAPPY` (`69.13 MiB`) | **Hoàn tất** | Đủ `3,208,359` dòng / `29` ngày trên cả 3 lớp (`-71.53%` & `-78.70%` dung lượng so với CSV) |
| Bộ 16 câu SQL đối chứng & phân tích (`benchmark_results.csv`) | **Hoàn tất** | `16/16` `SUCCEEDED`; full scan giảm `324.53 → 11.48 MiB` (`-96.46%`), lọc 1 ngày Snappy quét `0.491 MiB` (`-99.85%`) |
| Ảnh chụp `evidence/week2/*.png`, Worklog & AI Declaration | **Hoàn tất** | Đủ `8/8` ảnh + `benchmark_results.csv`; `WORKLOG_WEEK2.md` (`Hào: 8.5h`, `Nguyên: 8.5h`) |

**Thay đổi thực tế so với dự kiến ban đầu (Mục 7):**
- **Đổi `CTAS` sang `CREATE EXTERNAL TABLE + INSERT INTO`:** Workgroup `datalake-analytics-wg` bật `EnforceWorkGroupConfiguration: true` nên Athena chặn `external_location` trong `CTAS` (nếu bỏ thì dữ liệu rơi vào `athena-results/` sẽ bị Lifecycle xóa sau 14 ngày). Dùng `CREATE EXTERNAL TABLE` trỏ thẳng `processed/` + `INSERT INTO` giải quyết được mà vẫn giữ khóa `1 GB` & `SSE-KMS`.
- **Dùng `'parquet.compression'='NONE'` thay cho `'UNCOMPRESSED'`:** Athena Engine v3 tự chuyển `'UNCOMPRESSED'` về `GZIP` (`56.36 MiB`); kiểm tra lại bằng `pyarrow` thấy `'NONE'` mới tạo đúng Parquet không nén (`92.40 MiB`).
- **Sửa `UpdateBehavior: LOG` trên Glue Crawler:** Khi bật `CRAWL_NEW_FOLDERS_ONLY`, AWS Glue bắt buộc cả `UpdateBehavior` và `DeleteBehavior` phải đặt `LOG`.

### 8.4. Kế hoạch & Phân công Tuần 3 (`19/12/2026 – 25/12/2026`)

| Thành viên | Nhiệm vụ chính Tuần 3 | Sản phẩm & Minh chứng dự kiến |
| :--- | :--- | :--- |
| **Trịnh Văn Phú Hào** (`24110013`) | Viết file YAML (`week3-automation.yaml`), code Lambda (`LabRole`, không ghi cứng secret) & gắn S3 Event; upload `2` ngày holdout (`2025-01-30`, `2025-01-31`) test chạy tự động; dựng CloudWatch Dashboard + Alarm; viết script dựng lại hệ thống & xem Cost Explorer *(không dùng EC2/VPC nên không phát sinh SG)* | File YAML/code Lambda, script dựng lại hệ thống, ảnh Dashboard/Alarm/Logs & Cost Explorer vào `evidence/week3/`, commit nhánh `hao` |
| **Lê Đàm Nguyên** (`24110040` – Nhóm trưởng) | Chạy Athena `INSERT INTO` nạp `2` ngày mới vào Parquet Snappy (đếm đủ `3,475,204` dòng / `31` ngày) giữ mã hóa `SSE-KMS`; viết luật Glue Data Quality (`DQDL`) và SQL kiểm lỗi đối chiếu; tổng hợp báo cáo & `WORKLOG_WEEK3.md` | Câu SQL `INSERT INTO` & kiểm lỗi trong `sql/`, ảnh kết quả DQDL & Athena vào `evidence/week3/`, báo cáo & Worklog Tuần 3, commit nhánh `nguyen` |

---

## 9. Báo cáo Tuần 3 (`19/12/2026 – 25/12/2026`) & Kế hoạch Tuần 4

- **Số giờ thực tế Tuần 3:** Trịnh Văn Phú Hào (`24110013`): **`8.5` giờ** · Lê Đàm Nguyên (`24110040`): **`8.5` giờ**
- **Báo cáo chi tiết Tuần 3:** [`docs/REPORT_WEEK3.md`](docs/REPORT_WEEK3.md)
- **Nhật ký công việc Tuần 3 (Phụ lục A):** [`docs/WORKLOG_WEEK3.md`](docs/WORKLOG_WEEK3.md)
- **Khai báo sử dụng AI (Phụ lục B – cập nhật đến Tuần 3):** [`docs/AI_USAGE_DECLARATION.md`](docs/AI_USAGE_DECLARATION.md)

### 9.1. Thành phần bổ sung ở Tuần 3

```text
├── docs/
│   ├── REPORT_WEEK3.md               # Báo cáo Tuần 3 (tự động hóa, DQDL, Dashboard) & Kế hoạch Tuần 4
│   └── WORKLOG_WEEK3.md              # Bản tách Nhật ký công việc Tuần 3 (Phụ lục A)
├── infrastructure/
│   └── week3-automation.yaml         # CloudFormation tạo Lambda trigger, Permission, Alarm & CloudWatch Dashboard
├── scripts/
│   ├── lambda_trigger_crawler.py     # Mã nguồn Lambda (Python 3.11, LabRole, bắt CrawlerRunningException)
│   ├── upload_week3_incremental.sh   # Upload 2 ngày holdout (2025-01-30, 2025-01-31) kèm KMS CMK
│   ├── rebuild_all.sh                # Script dựng lại toàn bộ hạ tầng Tuần 1 → Tuần 3
│   └── generate_cost_comparison_md.py # Kiểm chứng & sinh bảng so sánh chi phí CSV vs Parquet
├── sql/
│   ├── 02_week3_incremental_and_dq.sql # INSERT INTO 2 ngày holdout & SQL kiểm lỗi đối chiếu (DQ_SUMMARY)
│   └── dqdl_trips_ruleset.dqdl       # Bộ 13 luật AWS Glue Data Quality (DQDL) cho trips_parquet_snappy
└── evidence/
    └── week3/                        # Ảnh chụp màn hình AWS Console (Lambda, Glue, DQDL, Dashboard, Alarm, Cost Explorer)
```

### 9.2. Tóm tắt kết quả Tuần 3

| Hạng mục | Trạng thái | Kết quả thực tế |
| :--- | :---: | :--- |
| Luồng tự động S3 Event → Lambda → Glue Crawler | **Hoàn tất** | Stack `datalake-automation` `CREATE_COMPLETE`; Lambda `Invocations: 2`, `Errors: 0` (bắt `CrawlerRunningException` an toàn), Glue Crawler đủ `31` partitions |
| Nạp tăng trưởng 2 ngày holdout vào Parquet Snappy | **Hoàn tất** | `INSERT INTO` quét `26.659 MiB`; khớp 100% **`3,475,204` dòng / `31` ngày** giữa `raw_csv` và `trips_parquet_snappy` |
| Glue Data Quality (`DQDL`) & SQL kiểm lỗi | **Hoàn tất** | `DQ score 69%` (`9/13 PASS`, `4/13 FAIL` do lỗi thật trong dữ liệu gốc NYC Taxi); khớp hoàn toàn với `DQ_SUMMARY` trên Athena |
| CloudWatch Dashboard (`1w`), Alarm & Cost Explorer | **Hoàn tất** | Dashboard nhúng bảng chi phí CSV vs Parquet (`Q00a`–`Q00f`) + metric Lambda; Alarm `Errors > 0` trạng thái **`OK`**; chi phí tích lũy `Dec 2026`: **`$0.60`** / `$50` |
| Bảo mật (`SSE-KMS`, `LabRole`, SG) & Chuẩn hóa minh chứng | **Hoàn tất** | Không hardcode secret; `SG = N/A` (100% Serverless); chuẩn hóa `evidence/week1..week3` bằng `git mv` (`71a00db`) |

### 9.3. Dựng lại toàn bộ hệ thống & Dọn dẹp đủ 3 Stack

- **Dựng lại tự động từ Tuần 1 → Tuần 3:**
  ```bash
  bash scripts/rebuild_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1
  ```
- **Xóa sạch toàn bộ tài nguyên (đúng thứ tự phụ thuộc để không lỗi `DELETE_FAILED`):**
  ```bash
  aws cloudformation delete-stack --region us-east-1 --stack-name datalake-automation
  aws cloudformation wait stack-delete-complete --region us-east-1 --stack-name datalake-automation

  aws cloudformation delete-stack --region us-east-1 --stack-name datalake-glue
  aws cloudformation wait stack-delete-complete --region us-east-1 --stack-name datalake-glue

  aws s3 rm s3://datalake-nyc-taxi-24110013-us-east-1 --recursive
  aws cloudformation delete-stack --region us-east-1 --stack-name datalake-foundation
  aws cloudformation wait stack-delete-complete --region us-east-1 --stack-name datalake-foundation
  ```

### 9.4. Kế hoạch Tuần 4 (`26/12/2026 – 01/01/2027`)

Chi tiết phân công kiểm thử tổng thể `31` ngày, xuất Cost Explorer theo tag, dọn tài nguyên, hoàn thiện `FINAL_REPORT` (`15–30` trang) và video demo `≤ 10` phút xem tại [`docs/REPORT_WEEK3.md` (Mục 7)](docs/REPORT_WEEK3.md#7-kế-hoạch-tuần-4-26122026--01012027--theo-checklist-môn-học).

---

## 10. Tổng kết Tuần 4 (`26/12/2026 – 01/01/2027`) & Đóng gói nộp cuối kỳ (`P620_24110013_24110040`)

- **Báo cáo Tuần 4:** [`docs/REPORT_WEEK4.md`](docs/REPORT_WEEK4.md)
- **Báo cáo tổng kết cuối kỳ (9 mục chuẩn + Least-Privilege Review Athena/Glue):** [`docs/FINAL_REPORT.md`](docs/FINAL_REPORT.md) · [`docs/FINAL_REPORT.docx`](docs/FINAL_REPORT.docx) · [`docs/FINAL_REPORT.pdf`](docs/FINAL_REPORT.pdf)
- **Nhật ký công việc Tuần 4 (kèm mục AI hỗ trợ 3 vế):** [`docs/WORKLOG_WEEK4.md`](docs/WORKLOG_WEEK4.md)
- **Khai báo sử dụng AI (Phụ lục B – đủ 4 tuần + 3 vế):** [`docs/AI_USAGE_DECLARATION.md`](docs/AI_USAGE_DECLARATION.md)

### 10.1. Thành phần bổ sung ở Tuần 4

```text
├── docs/
│   ├── REPORT_WEEK4.md                    # Báo cáo Tuần 4 & Pre-Submission Checklist (12 ô)
│   ├── FINAL_REPORT.md                    # Báo cáo tổng kết đồ án P620 (đủ 9 mục chuẩn, 15–30 trang khi xuất DOCX)
│   └── WORKLOG_WEEK4.md                   # Nhật ký công việc Tuần 4 kèm mục AI hỗ trợ 3 vế
├── scripts/
│   ├── cleanup_all.sh                     # Script xóa sạch 3 stack + S3 đúng thứ tự phụ thuộc (có xác nhận DELETE)
│   └── generate_week4_charts.py           # Sinh 3 biểu đồ phân tích 31 ngày (300 DPI, matplotlib)
├── sql/
│   ├── 03a_week4_sync_uncompressed_31days.sql # Đồng bộ 2 ngày holdout vào trips_parquet_uncompressed (chạy 1 lần)
│   └── 03_week4_e2e_31days.sql            # Bộ 17 truy vấn kiểm thử tổng thể 31 ngày (3,475,204 dòng)
└── evidence/
    └── week4/                             # Minh chứng Athena 31 ngày, S3 processed/, 3 biểu đồ, Cost Explorer & Cleanup
```

### 10.2. Tóm tắt kết quả Tuần 4 (tách rõ phần việc 2 thành viên)

| Hạng mục | Phụ trách | Trạng thái | Kết quả thực tế |
| :--- | :---: | :---: | :--- |
| Sơ đồ kiến trúc, `rebuild_all.sh`, `cleanup_all.sh` & Least-Privilege Review | **Hào** (`24110013`) | **Hoàn tất** | Sửa lỗi tham số `rebuild_all.sh`; xuất lại `docs/architecture_diagram.png` (`1537×908 px`); thêm `scripts/cleanup_all.sh` chuẩn `LF`; đối chiếu quyền tối thiểu `LabRole` (Athena/Glue/Lambda/KMS) |
| Kiểm thử toàn vẹn `31` ngày (`Q11`, S3 `processed/`, CSV & 3 biểu đồ) | **Nguyên** (`24110040`) | **Hoàn tất (`28/12`)** | Khớp 100% **`3,475,204` dòng / `31` ngày** trên cả 3 lớp (`2.036 s`); S3 `processed/`: `parquet_snappy/` **`74.3 MB`** (`-78.86%`) & `parquet_uncompressed/` **`99.1 MB`** (`-71.80%`); benchmark **`17/17 SUCCEEDED`** (`$0.004612`, giảm `-96.47%` full scan & `-99.87%` 1 ngày) & đủ 3 biểu đồ `300 DPI` |
| Video Demo Live trên AWS (`≤ 10` phút) | **Hào** (`04:58`) · **Nguyên** (`04:26`) | **Hoàn tất** | `Demo_P620_24110013_24110040.mp4`: **`09:25`** (`1280×720`, `39.98 MiB`), Hào trình bày kiến trúc & hạ tầng/CloudWatch/Cost, Nguyên trình bày Athena 31 ngày, Parquet, Glue DQDL `69%` & 3 biểu đồ |
| Cost Explorer (`01/12–28/12/2026`) & Tag Audit | **Hào** (`24110013`) | **Hoàn tất** | Tổng chi phí **`$0.77` / `$50.00`** (`1.54%`: KMS `$0.56`, Glue `$0.15`, CW `$0.02`, Athena `$0.02`, S3 `$0.01`, Lambda `$0.00`); đã kiểm chứng đủ tag `Project`/`Owner` trên CloudShell |
| Dọn dẹp sạch toàn bộ tài nguyên (`cleanup_all.sh`) | **Hào** (`24110013`) | **Hoàn tất (`29/12`)** | Đã xóa sạch 3 stack dự án, S3 `0` buckets, KMS CMK `b153dc04-...` chuyển **`Pending deletion`** (`2027-01-05`); lưu đủ 6 ảnh minh chứng tại `evidence/week4/cleanup_*.png` & bấm **End Lab** |
| Báo cáo cuối `FINAL_REPORT` (`15–30` trang) & Đóng gói `P620_24110013_24110040` | **Nguyên** (`24110040`) | **Hoàn tất (`29/12`)** | Hoàn thiện đủ 9 mục + số liệu `31` ngày + 6 ảnh cleanup; đã xuất `FINAL_REPORT.docx` & `FINAL_REPORT.pdf` (`15–30` trang) và đóng gói đủ 8/8 hạng mục `P620_24110013_24110040` |

### 10.3. Lệnh dọn dẹp sạch tài nguyên (Bước cuối cùng trước khi nộp)

```bash
bash scripts/cleanup_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1
```
