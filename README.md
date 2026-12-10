# Data Lake trên Amazon S3, AWS Glue và Amazon Athena

Đồ án thực hành môn Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 2026–2027  
Giảng viên hướng dẫn: ThS. Huỳnh Xuân Phụng  
Nhóm thực hiện:
- Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)
- Trịnh Văn Phú Hào – MSSV: `24110013`

## 1. Tổng quan hệ thống

Hệ thống xây dựng Data Lake phân vùng theo ngày trên môi trường **AWS Academy Learner Lab** (`us-east-1`, sử dụng `LabRole` có sẵn, tổng dữ liệu dưới `5 GB`, gắn tag `Project` và `Owner` cho tài nguyên):

- **Lưu trữ & Bảo mật (`Amazon S3` + `AWS KMS`)**: S3 bucket chia thành các thư mục `raw/` (lưu file CSV theo ngày `dt=YYYY-MM-DD/` và bảng `taxi_zone_lookup.csv`), `processed/` (lưu file Parquet không nén và nén Snappy) và `athena-results/`. Toàn bộ dữ liệu được mã hóa bằng khóa KMS tự tạo (`SSE-KMS` với `alias/datalake-s3-kms`, bật `S3 Bucket Key`), chặn truy cập công khai và gắn Bucket Policy từ chối request upload không mã hóa hoặc dùng sai KMS key.
- **Tự động cập nhật phân vùng mới (`S3 Event` + `AWS Lambda` + `AWS Glue Crawler`)**: Khi upload thêm thư mục ngày mới vào `raw/trips/`, sự kiện từ S3 gọi hàm Lambda (`Python 3.11`, `LabRole`) để kích hoạt Glue Crawler quét thư mục mới (`CRAWL_NEW_FOLDERS_ONLY`) và cập nhật vào Glue Data Catalog.
- **Kiểm tra chất lượng dữ liệu & Giám sát (`AWS Glue Data Quality` + `Amazon CloudWatch`)**: Kết hợp bộ luật DQDL trên Glue Catalog và truy vấn SQL kiểm tra các dòng lỗi nghiệp vụ (cước âm, quãng đường bằng 0, thiếu số khách, thời gian trả nhỏ hơn thời gian đón); theo dõi log và cảnh báo lỗi qua CloudWatch.
- **Phân tích SQL & So sánh chi phí (`Amazon Athena`)**: Cấu hình Athena Workgroup v3 giới hạn quét tối đa `1 GB`/query, chuyển dữ liệu sang Parquet bằng `CTAS` / `INSERT INTO`, chạy bộ câu truy vấn SQL phân tích và đo dung lượng quét giữa CSV, Parquet không nén và Parquet nén Snappy.

## 2. Cấu trúc thư mục hiện tại (Tuần 1)

```text
aws-datalake-s3-glue-athena/
├── .gitignore                        # Chặn commit credentials, key (.pem/.ppk) và dữ liệu lớn
├── README.md                         # Hướng dẫn triển khai, kiểm thử và dọn dẹp tài nguyên
├── requirements.txt                  # Thư viện Python cho script tách dữ liệu
├── docs/
│   ├── architecture_diagram.drawio   # Sơ đồ kiến trúc vẽ trên draw.io (bộ icon AWS4)
│   ├── Bao_Cao_Thiet_Ke_Va_Ke_Hoach_Data_Lake_S3_Glue_Athena.docx
│   ├── WORKLOG_WEEK1.md              # Nhật ký công việc Tuần 1 (Phụ lục A)
│   └── AI_USAGE_DECLARATION.md       # Bản khai báo sử dụng AI (Phụ lục B)
├── infrastructure/
│   └── week1-foundation.yaml         # CloudFormation tạo KMS CMK, S3 Bucket, Bucket Policy, Athena WG
├── scripts/
│   ├── prepare_nyc_taxi_data.py      # Tách file Parquet NYC Taxi thành CSV theo ngày + 2 ngày holdout
│   └── verify_week1_security.sh      # Script test 3 kịch bản bảo mật S3/KMS trên CloudShell
└── evidence/
    └── w1/                           # Thư mục lưu ảnh chụp màn hình minh chứng Tuần 1
```

## 3. Triển khai hạ tầng Tuần 1 (AWS CloudShell)

Mở AWS CloudShell ở region `us-east-1`, kiểm tra thông tin tài khoản Lab:

```bash
aws sts get-caller-identity
aws configure get region
```

Triển khai stack CloudFormation nền tảng (đổi `BucketName` nếu bị trùng tên trên S3):

```bash
aws cloudformation deploy \
  --region us-east-1 \
  --stack-name datalake-foundation \
  --template-file infrastructure/week1-foundation.yaml \
  --parameter-overrides \
    ProjectName=DataLake-S3-Glue-Athena \
    OwnerName=24110013 \
    BucketName=datalake-nyc-taxi-24110013-us-east-1
```

## 4. Kiểm thử chính sách bảo mật S3 & KMS

Chạy script kiểm tra trên CloudShell để xác nhận upload không mã hóa và upload bằng khóa `aws/s3` mặc định đều bị chặn (`AccessDenied`), chỉ cho phép upload khi truyền đúng ARN khóa KMS CMK của nhóm:

```bash
bash scripts/verify_week1_security.sh datalake-foundation us-east-1
```

*Lưu ý khi upload dữ liệu bằng CLI hoặc Console:* do Bucket Policy kiểm tra trực tiếp header mã hóa trên mỗi request `PutObject`, khi dùng `aws s3 cp` hoặc `aws s3 sync` cần truyền kèm `--sse aws:kms --sse-kms-key-id <KmsKeyArnOut>`.

## 5. Chuẩn bị bộ dữ liệu NYC Taxi (chạy trên máy cá nhân)

Tải 1 tháng dữ liệu Yellow Taxi (ví dụ `yellow_tripdata_2025-01.parquet`) và file `taxi_zone_lookup.csv` từ trang dữ liệu mở của NYC TLC, sau đó cài thư viện và tách file CSV theo ngày:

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

## 6. Dọn dẹp tài nguyên sau buổi thực hành

Trước khi xóa CloudFormation stack, cần xóa hết object bên trong S3 bucket (nếu còn file, S3 sẽ báo lỗi `DELETE_FAILED`). Sau khi xóa stack, khóa KMS sẽ chuyển sang trạng thái chờ xóa 7 ngày (`PendingDeletion`) và không bị tính phí duy trì:

```bash
aws s3 rm s3://datalake-nyc-taxi-24110013-us-east-1 --recursive
aws cloudformation delete-stack --region us-east-1 --stack-name datalake-foundation
```
