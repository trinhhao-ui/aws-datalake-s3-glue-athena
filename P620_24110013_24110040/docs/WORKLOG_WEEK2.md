# Phụ lục A – Nhật ký Công việc Hàng tuần (Tuần 2)

**Tuần:** 2 (từ ngày 12/12/2026 đến 18/12/2026)  
**Sinh viên:** Trịnh Văn Phú Hào – MSSV: `24110013`

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 13/12 | Nghiên cứu AWS Glue Data Catalog, cơ chế `CRAWL_NEW_FOLDERS_ONLY`, quy tắc tách 2 S3 target (`raw/trips/` và `raw/zones/`) và giới hạn Glue trên Learner Lab (`≤ 10` workers, concurrency `1`, `LabRole`) | 2.5 | AWS Glue Crawler, Glue Data Catalog, IAM (`LabRole`) | `infrastructure/week2-glue.yaml` | Lưu ý nếu trỏ chung vào `raw/` sẽ bị gộp nhầm schema giữa bảng `trips` và `zones` nên tách thành 2 `S3Targets` riêng |
| 15/12 | Viết template CloudFormation `week2-glue.yaml` (gắn tag `Project`/`Owner`) và script `upload_week2_raw.sh` đồng bộ dữ liệu CSV kèm `--sse aws:kms` đúng ARN CMK Tuần 1 | 2.5 | CloudFormation, AWS Glue, S3, KMS | `infrastructure/week2-glue.yaml`; `scripts/upload_week2_raw.sh` | Đọc lại tài liệu `AWS::Glue::Crawler` thấy `Tags` dùng dạng key-value map thay vì danh sách `{Key, Value}` như S3/KMS nên đã sửa đúng cú pháp |
| 16/12 | Đồng bộ nhánh `hao` theo `main`; bật Learner Lab (`us-east-1`), upload đủ `29` ngày CSV (`324.53 MiB`) + `zones` (`10.50 KiB`) lên S3 với `SSE-KMS` (`BucketKey: True`); deploy stack `datalake-glue` (`CREATE_COMPLETE`), chạy Crawler (`42 s`, `0.121` DPU-hours) tạo bảng `trips` (`29` partitions) & `zones`; chụp 4 ảnh full màn hình (Account ID, Region, giờ) rồi bấm **End Lab** | 3.5 | S3, KMS, CloudFormation, Glue Crawler & Data Catalog | `evidence/week2/s3_raw_partitions.png`; `evidence/week2/cfn_glue_stack.png`; `evidence/week2/glue_crawler_run.png`; `evidence/week2/glue_catalog_tables.png`; commit `2589181` | 1) Stack `datalake-glue` lần đầu rollback do `CRAWL_NEW_FOLDERS_ONLY` bắt buộc cả `UpdateBehavior` và `DeleteBehavior` là `LOG` → đã sửa `week2-glue.yaml` và deploy lại thành công.<br>2) Upload tuần tự bị chậm/treo từ file thứ 9 → chuyển sang upload song song 4 luồng và kiểm tra lại `head-object` xác nhận đủ `30/30` file mã hóa CMK |
| **Tổng cộng** | | **8.5** | | | |

---

**Tuần:** 2 (từ ngày 12/12/2026 đến 18/12/2026)  
**Sinh viên:** Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 14/12 | Thiết kế kịch bản chuyển đổi Parquet (`NONE` vs `SNAPPY`), chọn bộ 10 câu SQL phân tích NYC Yellow Taxi (`JOIN`, `CTE`, Window Functions, Partition Pruning) và thống nhất công thức tính `Billed` tối thiểu `10 MB/query` | 2.5 | Amazon Athena (Engine v3), Glue Data Catalog | `sql/00_ctas_parquet.sql`; `sql/01_analytics_queries.sql` | Bảng `trips` trong Glue Catalog có cột thời gian đọc dạng `string` và ô số trống (`NULL`) nên cần ép kiểu `TRY_CAST` trước khi ghi ra Parquet |
| 15/12 | Viết bộ lệnh trong `00_ctas_parquet.sql`, 16 truy vấn trong `01_analytics_queries.sql` và script `benchmark_athena_week2.py` tự động đo `DataScannedInBytes`, `Billed` và `EngineExecutionTimeInMillis` | 2.5 | Amazon Athena, Python (`boto3`) | `sql/00_ctas_parquet.sql`; `sql/01_analytics_queries.sql`; `scripts/benchmark_athena_week2.py`; `requirements.txt` | Kiểm tra tên đủ 20 cột từ `trips.csv` (có `cbd_congestion_fee`, `airport_fee`) và tách `import boto3` để script hỗ trợ `--help` sạch trên `.venv` |
| 17/12 | Bật Learner Lab (`us-east-1`), tạo 2 bảng Parquet trong `processed/` (`92.40 MiB` & `69.13 MiB`, đủ `3,208,359` dòng / `29` ngày), chạy benchmark 16 câu SQL (`16/16` thành công), chụp 4 ảnh full màn hình (Account ID, Region, giờ) vào `evidence/week2/`, hoàn thiện số liệu vào `REPORT_WEEK2.md` & `README.md` rồi bấm **End Lab** | 3.5 | Amazon Athena (Engine v3), S3 (`processed/`), Glue Catalog | `evidence/week2/athena_ctas_parquet.png`; `evidence/week2/s3_processed_sizes.png`; `evidence/week2/athena_row_check.png`; `evidence/week2/athena_queries_sample.png`; `evidence/week2/benchmark_results.csv`; commit `04b868d` | 1) Workgroup bật `EnforceWorkGroupConfiguration=true` nên chặn `CTAS external_location` → chuyển sang `CREATE EXTERNAL TABLE` + `INSERT INTO` để vừa giữ khóa `1 GB` & `SSE-KMS`, vừa ghi thẳng vào `processed/`.<br>2) `parquet.compression='UNCOMPRESSED'` bị Athena v3 fallback về `GZIP` (`56.36 MiB`) → kiểm tra bằng `pyarrow` và sửa thành `'NONE'` để ra đúng `UNCOMPRESSED` (`92.40 MiB`), chạy lại benchmark chuẩn |
| **Tổng cộng** | | **8.5** | | | |
