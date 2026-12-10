# Phụ lục A – Nhật ký Công việc Hàng tuần (Tuần 1)

**Tuần:** 1 (từ ngày 08/12/2026 đến 14/12/2026)  
**Sinh viên:** Trịnh Văn Phú Hào – MSSV: 24110013

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 08/12 | Đọc quy định giới hạn Learner Lab, lên sơ đồ kiến trúc v1 trên draw.io với bộ icon AWS4 | 3.0 | S3, Glue Crawler, Athena, KMS, Lambda, CloudWatch | `docs/architecture_diagram.drawio` | Tách luồng Athena CTAS riêng khỏi luồng Crawler và chọn chế độ `CRAWL_NEW_FOLDERS_ONLY` để không quét lại các ngày cũ |
| 09/12 | Viết CloudFormation `week1-foundation.yaml`, script `verify_week1_security.sh`, `README.md` và `.gitignore` | 2.5 | CloudFormation, KMS, S3 Bucket Policy, Athena Workgroup | `infrastructure/week1-foundation.yaml`; `scripts/verify_week1_security.sh` | Nếu chỉ chặn thiếu `aws:kms` thì vẫn upload được bằng key mặc định `aws/s3` → thêm rule `DenyWrongKmsKeyUploads` bắt buộc đúng ARN của CMK |
| [Điền ngày] | [Chờ chạy trên AWS Lab] Deploy stack `datalake-foundation` ở `us-east-1`, chạy 3 bài test bảo mật trên CloudShell, chụp ảnh màn hình và push lên GitHub | 2.5 | IAM (`LabRole`), CloudFormation, S3, KMS, Athena | `evidence/w1/cfn_stack.png`; `evidence/w1/security_probe.png`; git commit | Ghi lại lỗi thực tế gặp phải khi chạy trên CloudShell và cách xử lý |
| **Tổng cộng** | | **8.0** | | | |

---

**Tuần:** 1 (từ ngày 08/12/2026 đến 14/12/2026)  
**Sinh viên:** Lê Đàm Nguyên – MSSV: 24110040 (Nhóm trưởng)

| Ngày | Công việc đã thực hiện | Số giờ | Dịch vụ / Tài nguyên AWS | Minh chứng (link / tệp) | Vấn đề gặp phải & Cách giải quyết |
| :--- | :--- | :---: | :--- | :--- | :--- |
| [Điền ngày] | [Chờ cập nhật] Xem cấu trúc cột của bộ dữ liệu NYC Yellow Taxi, cách chia thư mục `dt=YYYY-MM-DD/` và quy định tính phí tối thiểu 10 MB/query của Athena | 2.5 | S3, Glue Data Catalog, Athena | `docs/Bao_Cao_Thiet_Ke_Va_Ke_Hoach_Data_Lake_S3_Glue_Athena.docx` | Một số cột số nguyên có giá trị NULL dễ bị pandas xuất thành số thập phân (`1.0`) và tên khu vực trong file zones có dấu phẩy làm lệch cột CSV |
| [Điền ngày] | [Chờ cập nhật] Tải dữ liệu NYC Yellow Taxi 1 tháng + `taxi_zone_lookup.csv`, chạy `prepare_nyc_taxi_data.py` (tách riêng 2 ngày cuối) và commit lên GitHub | 3.5 | Python local (`pandas`, `pyarrow`) | `scripts/prepare_nyc_taxi_data.py`; `dataset_manifest.json`; git commit | Ghi lại tổng số dòng, tổng dung lượng CSV (< 5 GB) và lỗi phát sinh nếu có |
| [Điền ngày] | [Chờ chạy trên AWS Lab] Đăng nhập AWS Console (`us-east-1`), kiểm tra cấu hình mã hóa S3, thẻ tag `Project`/`Owner` và giới hạn 1 GB của Athena Workgroup | 2.0 | AWS Console (`us-east-1`), S3, KMS, Athena | `evidence/w1/member2_console_verify.png` | Ghi nhận kết quả kiểm tra trực tiếp trên tài khoản Lab |
| **Tổng cộng** | | **8.0** | | | |
