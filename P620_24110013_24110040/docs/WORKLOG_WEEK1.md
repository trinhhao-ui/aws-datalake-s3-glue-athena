# Phụ lục A – Nhật ký Công việc Hàng tuần (Tuần 1)

**Tuần:** 1 (từ ngày 08/12/2026 đến 11/12/2026)  
**Sinh viên:** Trịnh Văn Phú Hào – MSSV: 24110013

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 08/12 | Xem giới hạn của Learner Lab, vẽ sơ đồ kiến trúc v1 trên draw.io | 3.0 | S3, Glue Crawler, Athena, KMS, Lambda, CloudWatch | `docs/architecture_diagram.drawio`; `docs/architecture_diagram.png` | Ô KMS trên draw.io chỉ hiện khung đỏ trống do sai mã icon, đã sửa từ `kms` sang `key_management_service` và thêm `strokeColor=#ffffff` |
| 09/12 | Tạo repo GitHub, viết `week1-foundation.yaml`, `verify_week1_security.sh`, `README.md`, `.gitignore`; tạo 4 nhánh `main`, `develop`, `hao`, `nguyen` | 2.5 | CloudFormation, KMS, S3 Bucket Policy, Athena Workgroup | `infrastructure/week1-foundation.yaml`; `scripts/verify_week1_security.sh`; commit `c8d4757` *(push `10/12`)* | Push Git bị lỗi 403 vì máy còn lưu tài khoản GitHub cũ nên đã xóa trong Windows Credential Manager; bổ sung thêm rule `DenyWrongKmsKeyUploads` để chặn upload bằng khóa `aws/s3` mặc định |
| 10/12 | Mở Learner Lab (`us-east-1`), deploy stack `datalake-foundation`, chạy `verify_week1_security.sh` kiểm tra 3 trường hợp upload và chụp 9 ảnh full màn hình | 3.0 | IAM (`LabRole`), CloudFormation, S3, KMS, Athena | `evidence/week1/*.png` (9 ảnh); commit `1c52d15` | Lần deploy đầu chỉ ghi `Owner=24110013` nên đã chạy cập nhật lại stack với `Owner=24110013-24110040` cho đủ cả hai thành viên |
| **Tổng cộng** | | **8.5** | | | |

---

**Tuần:** 1 (từ ngày 08/12/2026 đến 11/12/2026)  
**Sinh viên:** Lê Đàm Nguyên – MSSV: 24110040 (Nhóm trưởng)

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 08/12 | Xem các cột của bộ dữ liệu NYC Yellow Taxi, thống nhất cách chia thư mục ngày `dt=YYYY-MM-DD/` trên S3 và lưu ý mức tính phí tối thiểu 10 MB/query của Athena | 2.5 | S3, Glue Data Catalog, Athena | `docs/architecture_diagram.png`; `README.md` | Các cột mã số và số khách có ô trống (NULL) bị pandas ép sang số thực (`1.0`) và tên khu vực có dấu phẩy dễ làm lệch cột CSV, đã xử lý bằng cách ép kiểu `Int64` và thay dấu phẩy trong file zones |
| 09/12 | Tải `yellow_tripdata_2025-01.parquet` + `taxi_zone_lookup.csv`, chạy `prepare_nyc_taxi_data.py` tách ra 29 ngày đầu + 2 ngày cuối giữ lại (`351.46 MiB`) | 3.5 | Python local (`pandas`, `pyarrow`), dữ liệu cho S3 `raw/` | `scripts/prepare_nyc_taxi_data.py`; `requirements.txt`; `evidence/week1/dataset_manifest.json`; `evidence/week1/dataset_prep_log.txt` | File gốc có 22 dòng ghi nhầm sang tháng khác nên lọc giữ đúng `3,475,204` dòng của `2025-01`; đồng thời bỏ giới hạn phiên bản cũ trong `requirements.txt` để chạy được với `pandas 3.x` |
| 10/12 | Vào AWS Console (`us-east-1`) kiểm tra lại mã hóa S3, tag `Project`/`Owner` (`24110013-24110040`), giới hạn 1 GB trên Athena Workgroup, tổng hợp báo cáo rồi tắt Lab | 2.0 | AWS Console (`us-east-1`), S3, KMS, Athena, CloudFormation | `evidence/week1/cfn_tags.png`; `evidence/week1/athena_wg.png`; `docs/WORKLOG_WEEK1.md`; commit `00ca878` | Kiểm tra thấy các tài nguyên đã nhận đủ tag và bấm End Lab ngay sau khi xong để tiết kiệm ngân sách Lab |
| **Tổng cộng** | | **8.0** | | | |
