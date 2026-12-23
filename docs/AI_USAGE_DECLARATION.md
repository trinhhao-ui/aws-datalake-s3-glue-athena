# Phụ lục B – Bản khai báo Sử dụng AI (Cập nhật đến Tuần 3)

## 1. Tuần 1 (08/12/2026 – 11/12/2026)

| Phần công việc | Công cụ AI | Nội dung đã hỏi / Mục đích sử dụng | Cách kiểm tra và điều chỉnh kết quả |
| :--- | :--- | :--- | :--- |
| Sơ đồ kiến trúc (`docs/architecture_diagram.drawio`) | Gemini | Hỏi cách sắp xếp luồng S3 – Lambda – Glue – Athena và tạo khung file draw.io | Mở trên draw.io sửa lại lỗi mất icon KMS (`key_management_service` + `strokeColor=#ffffff`), kiểm tra lại tên dịch vụ cho đúng giới hạn Learner Lab rồi xuất ra PNG |
| File CloudFormation `week1-foundation.yaml` & `verify_week1_security.sh` | Gemini | Nhờ viết mẫu YAML tạo KMS key dùng `LabRole`, S3 Bucket Policy chặn upload không mã hóa và Athena Workgroup 1 GB | Tự đọc lại từng rule, thêm điều kiện chặn upload bằng khóa `aws/s3` mặc định (`DenyWrongKmsKeyUploads`), chạy deploy thật trên `us-east-1` và test đủ 3 trường hợp trên CloudShell |
| Script cắt dữ liệu (`scripts/prepare_nyc_taxi_data.py`) | Gemini | Nhờ viết script Python tách file Parquet NYC Taxi ra từng thư mục CSV theo ngày `dt=YYYY-MM-DD/` | Xóa đoạn code đếm lỗi chưa cần ở Tuần 1, ép kiểu `Int64` cho cột số nguyên có ô trống, xử lý dấu phẩy ở `taxi_zone_lookup.csv` và chạy thật trên dữ liệu tháng 01/2025 (`3,475,204` dòng, `351.46 MiB`) |
| Báo cáo Tuần 1 & `README.md` | Gemini | Nhờ gợi ý bố cục trình bày và lệnh mẫu cho `README.md` | Cắt gọn chỉ giữ các mục yêu cầu của Tuần 1, tự chạy lấy 9 ảnh màn hình AWS thật và điền số liệu thực tế của hai thành viên |

---

## 2. Tuần 2 (12/12/2026 – 18/12/2026)

| Phần công việc | Công cụ AI | Nội dung đã hỏi / Mục đích sử dụng | Cách kiểm tra và điều chỉnh kết quả |
| :--- | :--- | :--- | :--- |
| File CloudFormation `week2-glue.yaml` & `upload_week2_raw.sh` | Gemini | Nhờ viết mẫu YAML tạo Glue Database, Glue Crawler dùng `LabRole` và script upload `29` ngày CSV lên S3 kèm KMS CMK | Tự chạy deploy trên `us-east-1` phát hiện lỗi `SchemaChangePolicy`, tự sửa `UpdateBehavior` sang `LOG` cho đúng điều kiện `CRAWL_NEW_FOLDERS_ONLY`, kiểm tra `head-object` đủ `30/30` file và xác nhận Crawler tạo đúng 2 bảng `trips` (`29` partitions) & `zones` |
| Nhật ký Tuần 2 (`docs/WORKLOG_WEEK2.md`) | Gemini | Nhờ gợi ý cách sắp xếp bảng worklog Tuần 2 bám sát mẫu Tuần 1 | Tự điền số giờ thực tế (`8.5h`), đối chiếu lại thời gian chạy Crawler (`42 s`, `0.121` DPU-hours) và chèn 4 ảnh chụp full màn hình AWS Console vào `evidence/week2/` |
| File SQL `00_ctas_parquet.sql` & `01_analytics_queries.sql` | Gemini | Nhờ viết mẫu tạo 2 bảng Parquet (`NONE` / `SNAPPY`) và 16 câu SQL đối chứng + phân tích NYC Taxi | Khi chạy trên `datalake-analytics-wg` gặp lỗi `CTAS external_location` bị chặn và lỗi `UNCOMPRESSED` fallback về `GZIP`; tự đổi sang `CREATE EXTERNAL TABLE` + `INSERT INTO` dùng `'parquet.compression'='NONE'`, kiểm tra codec bằng `pyarrow` và chạy pass `16/16` câu trên AWS |
| Script `benchmark_athena_week2.py` & `REPORT_WEEK2.md` | Gemini | Nhờ viết script `boto3` đo `Data scanned` / `Billed` và dàn ý báo cáo Tuần 2 + kế hoạch Tuần 3 | Tự chạy trên `.venv`, đối chiếu file `evidence/week2/benchmark_results.csv` và điền số liệu thật (`324.53 MiB` vs `92.40 MiB` vs `69.13 MiB`) kèm ảnh chụp Athena/S3 vào báo cáo |

---

## 3. Tuần 3 (19/12/2026 – 25/12/2026)

| Phần công việc | Công cụ AI | Nội dung đã hỏi / Mục đích sử dụng | Cách kiểm tra và điều chỉnh kết quả |
| :--- | :--- | :--- | :--- |
| Hạ tầng & Script Tuần 3 (`week3-automation.yaml`, `lambda_trigger_crawler.py`, `upload_week3_incremental.sh`, `rebuild_all.sh`) | Gemini | Nhờ tạo mẫu CloudFormation Lambda trigger Glue Crawler (`LabRole`), CloudWatch Alarm, Dashboard chứa bảng chi phí CSV vs Parquet và script dựng lại hệ thống Tuần 1 → 3 | Deploy thật trên `us-east-1` (`datalake-automation` `CREATE_COMPLETE`), sửa đường dẫn `incremental_staging`, test upload 2 ngày holdout xác nhận Lambda bắt `CrawlerRunningException` (`453.48 ms`, `Errors: 0`), Alarm `OK`, Dashboard `1w` hiển thị đủ `Q00a`–`Q00f` & biểu đồ Lambda |
| SQL tăng trưởng & Data Quality (`02_week3_incremental_and_dq.sql`, `dqdl_trips_ruleset.dqdl`) | Gemini | Nhờ viết câu `INSERT INTO` lọc 2 ngày holdout (`2025-01-30`, `2025-01-31`), SQL kiểm lỗi đối chiếu và bộ luật `DQDL` | Đối chiếu đủ 20 cột + `TRY_CAST` khớp `00_ctas_parquet.sql`, chạy thật trên Athena (`INSERT INTO` quét `26.659 MiB`, khớp `3,475,204` dòng / `31` ngày) và Glue Data Quality (`DQ score 69%`, `9/13 PASS`, `4/13 FAIL`; giữ nguyên kết quả lỗi gốc NYC Taxi) |
| Bảng chi phí & tài liệu Tuần 3 (`generate_cost_comparison_md.py`, `REPORT_WEEK3.md`, `WORKLOG_WEEK3.md`) | Gemini | Nhờ viết script kiểm chứng chi phí từ `benchmark_results.csv`, chuẩn hóa naming `evidence/week1..week3` bằng `git mv` và dựng khung báo cáo/worklog Tuần 3 | Chạy `.venv` xác nhận `Q00a`–`Q00f` và tổng 16 câu SQL = `$0.002735` (phát hiện và sửa số nhẩm lệch); cập nhật số liệu thật AWS, Cost Explorer `Dec 2026` (`$0.60`), ảnh thật trong `evidence/week3/` và số giờ thực tế (`Hào: 8.5h`, `Nguyên: 8.5h`) |

---

## Bảng phân công đóng góp của nhóm *(Bảng chung cả 4 tuần)*

| Sinh viên | Trách nhiệm chính | Tổng số giờ (4 tuần) | Chữ ký |
| :--- | :--- | :---: | :--- |
| Sinh viên 1: Trịnh Văn Phú Hào (`24110013`) | CloudFormation IaC, KMS CMK & S3 Bucket Policy, luồng S3 Event + Lambda + Glue Crawler, CloudWatch, kiểm tra quyền `LabRole`, Cost Explorer & xóa tài nguyên | `25.5h` *(Tuần 1: `8.5h`, Tuần 2: `8.5h`, Tuần 3: `8.5h` – chốt tổng ở Tuần 4)* | |
| Sinh viên 2: Lê Đàm Nguyên (`24110040` – Nhóm trưởng) | Chuẩn bị dữ liệu NYC Taxi theo ngày, chuyển Parquet bằng Athena `CTAS` / `INSERT INTO`, Glue Data Quality & SQL kiểm lỗi, 10+ câu SQL phân tích, đo chi phí & vẽ biểu đồ | `25.0h` *(Tuần 1: `8.0h`, Tuần 2: `8.5h`, Tuần 3: `8.5h` – chốt tổng ở Tuần 4)* | |

Chúng tôi xin cam đoan dự án này là sản phẩm do chính chúng tôi thực hiện trên tài khoản AWS Learner Lab của nhóm, và mọi sự hỗ trợ từ AI cũng như các nguồn tài liệu bên ngoài đều đã được khai báo đầy đủ ở trên.
