# Phụ lục A – Nhật ký Công việc Hàng tuần (Tuần 2)

**Tuần:** 2 (từ ngày 12/12/2026 đến 18/12/2026)  
**Sinh viên:** Trịnh Văn Phú Hào – MSSV: `24110013`

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 13/12 | Nghiên cứu AWS Glue Data Catalog, cơ chế `CRAWL_NEW_FOLDERS_ONLY`, quy tắc tách 2 S3 target (`raw/trips/` và `raw/zones/`) và giới hạn Glue trên Learner Lab (`≤ 10` workers, concurrency `1`, `LabRole`) | 2.5 | AWS Glue Crawler, Glue Data Catalog, IAM (`LabRole`) | `infrastructure/week2-glue.yaml` | Lưu ý nếu trỏ chung vào `raw/` sẽ bị gộp nhầm schema giữa bảng `trips` và `zones` nên tách thành 2 `S3Targets` riêng |
| 15/12 | Viết template CloudFormation `week2-glue.yaml` (gắn tag `Project`/`Owner`) và script `upload_week2_raw.sh` đồng bộ dữ liệu CSV kèm `--sse aws:kms` đúng ARN CMK Tuần 1 | 2.5 | CloudFormation, AWS Glue, S3, KMS | `infrastructure/week2-glue.yaml`; `scripts/upload_week2_raw.sh` | Đọc lại tài liệu `AWS::Glue::Crawler` thấy `Tags` dùng dạng key-value map thay vì danh sách `{Key, Value}` như S3/KMS nên đã sửa đúng cú pháp |
| 16/12 | Đồng bộ nhánh `hao` theo `main`; bật Learner Lab (`us-east-1`), upload đủ `29` ngày CSV (`324.53 MiB`) + `zones` (`10.50 KiB`) lên S3 với `SSE-KMS` (`BucketKey: True`); deploy stack `datalake-glue` (`CREATE_COMPLETE`), chạy Crawler (`42 s`, `0.121` DPU-hours) tạo bảng `trips` (`29` partitions) & `zones`; chụp 4 ảnh full màn hình (Account ID, Region, giờ) rồi bấm **End Lab** | 3.5 | S3, KMS, CloudFormation, Glue Crawler & Data Catalog | `evidence/w2/s3_raw_partitions.png`; `evidence/w2/cfn_glue_stack.png`; `evidence/w2/glue_crawler_run.png`; `evidence/w2/glue_catalog_tables.png` | 1) Stack `datalake-glue` lần đầu rollback do `CRAWL_NEW_FOLDERS_ONLY` bắt buộc cả `UpdateBehavior` và `DeleteBehavior` là `LOG` → đã sửa `week2-glue.yaml` và deploy lại thành công.<br>2) Upload tuần tự bị chậm/treo từ file thứ 9 → chuyển sang upload song song 4 luồng và kiểm tra lại `head-object` xác nhận đủ `30/30` file mã hóa CMK |
| **Tổng cộng** | | **8.5** | | | |

---

**Tuần:** 2 (từ ngày 12/12/2026 đến 18/12/2026)  
**Sinh viên:** Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| | | | | | |
| | | | | | |
| | | | | | |
| **Tổng cộng** | | | | | |
