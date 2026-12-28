# Phụ lục B – Bản khai báo Sử dụng AI (Cập nhật đến Tuần 4)

## 1. Tuần 1 (08/12/2026 – 11/12/2026)

| Phần công việc | Công cụ | Nội dung đã hỏi | Kết quả tạo ra | Cách kiểm tra và chỉnh sửa |
| :--- | :--- | :--- | :--- | :--- |
| Sơ đồ kiến trúc (`docs/architecture_diagram.drawio`) | Gemini 4 Neon | Hỏi cách sắp xếp luồng S3 – Lambda – Glue – Athena trên Learner Lab và tạo khung file `draw.io` | Khung sơ đồ kiến trúc `architecture_diagram.drawio` | Mở trên `draw.io` sửa lỗi mất icon KMS (`key_management_service` + `strokeColor=#ffffff`), chỉnh đường dây bị đè chữ, rà lại tên dịch vụ cho đúng giới hạn Learner Lab rồi xuất PNG |
| File CloudFormation `week1-foundation.yaml` & `verify_week1_security.sh` | Gemini 4 Neon | Nhờ viết mẫu YAML tạo KMS CMK dùng `LabRole`, S3 Bucket Policy chặn upload không mã hóa, Athena Workgroup `1 GB` và script test bảo mật bash | Template `week1-foundation.yaml` và script `verify_week1_security.sh` | Đọc lại từng rule, bổ sung `DenyWrongKmsKeyUploads` chặn khóa `aws/s3` mặc định, cập nhật tag `Owner=24110013-24110040`, deploy thật trên `us-east-1` (`0567-4580-1691`) và chạy pass `3/3` bài test trên CloudShell |
| Script cắt dữ liệu (`scripts/prepare_nyc_taxi_data.py`) | Gemini 4 Neon | Nhờ viết script Python tách file Parquet NYC Taxi ra từng thư mục CSV theo ngày `dt=YYYY-MM-DD/` | Script `prepare_nyc_taxi_data.py` | Xóa đoạn code đếm lỗi chưa cần ở Tuần 1, ép kiểu `Int64` cho cột số nguyên có ô trống (`NULL`), xử lý dấu phẩy ở `taxi_zone_lookup.csv` và chạy thật trên dữ liệu tháng `01/2025` (`3,475,204` dòng, `351.46 MiB`) |
| Báo cáo Tuần 1 & `README.md` | Gemini 4 Neon | Nhờ gợi ý bố cục trình bày và lệnh mẫu cho tài liệu Tuần 1 | Bố cục mẫu cho `README.md` và tài liệu Tuần 1 | Cắt gọn chỉ giữ các mục yêu cầu của Tuần 1, tự chụp `9` ảnh màn hình AWS thật và viết lại báo cáo, worklog theo số liệu thực tế của hai thành viên |

---

## 2. Tuần 2 (12/12/2026 – 18/12/2026)

| Phần công việc | Công cụ | Nội dung đã hỏi | Kết quả tạo ra | Cách kiểm tra và chỉnh sửa |
| :--- | :--- | :--- | :--- | :--- |
| File CloudFormation `week2-glue.yaml` & `upload_week2_raw.sh` | Gemini 4 Neon | Nhờ viết mẫu YAML tạo Glue Database, Glue Crawler dùng `LabRole` (`2` S3 targets `raw/trips/`, `raw/zones/`, bật `CRAWL_NEW_FOLDERS_ONLY`) và script upload `29` ngày CSV kèm KMS CMK | Khung mẫu `AWS::Glue::Database`, `AWS::Glue::Crawler` và khung lệnh bash `aws s3 sync/cp` kèm `--sse aws:kms` | Tự deploy thật trên `us-east-1` phát hiện lỗi rollback do `CRAWL_NEW_FOLDERS_ONLY` bắt buộc cả `UpdateBehavior` và `DeleteBehavior` là `LOG` nên đã sửa `week2-glue.yaml`; sửa cú pháp `Tags` của Glue Crawler sang key-value map; kiểm tra `head-object` đủ `30/30` file mã hóa CMK và chạy Crawler thật (`42 s`, `0.121` DPU-hours) |
| Nhật ký Tuần 2 (`docs/WORKLOG_WEEK2.md`) | Gemini 4 Neon | Nhờ gợi ý bố cục bảng worklog Tuần 2 bám sát mẫu Tuần 1 | Bảng mẫu nhật ký công việc Tuần 2 | Tự điền số giờ thực tế (`8.5h`), đối chiếu thời gian chạy Crawler và chụp `4` ảnh full màn hình AWS Console lưu vào `evidence/week2/` |
| File SQL `00_ctas_parquet.sql` & `01_analytics_queries.sql` | Gemini 4 Neon | Nhờ viết mẫu tạo `2` bảng Parquet (`NONE` / `SNAPPY`) và `16` câu SQL đối chứng + phân tích NYC Taxi | Câu lệnh chuyển Parquet và `16` câu SQL phân tích mẫu | Khi chạy trên `datalake-analytics-wg` gặp lỗi `CTAS external_location` bị chặn và lỗi `UNCOMPRESSED` fallback về `GZIP`; đổi sang `CREATE EXTERNAL TABLE` + `INSERT INTO` dùng `'parquet.compression'='NONE'`, kiểm tra codec bằng `pyarrow` và chạy pass `16/16` câu trên AWS |
| Script `benchmark_athena_week2.py` & `REPORT_WEEK2.md` | Gemini 4 Neon | Nhờ viết script `boto3` đo `Data scanned` / `Billed` và dàn ý báo cáo Tuần 2 + kế hoạch Tuần 3 | Script `benchmark_athena_week2.py` và dàn ý `REPORT_WEEK2.md` | Tự chạy trên `.venv`, đối chiếu file `evidence/week2/benchmark_results.csv` và điền số liệu thật (`324.53 MiB` vs `92.40 MiB` vs `69.13 MiB`) kèm ảnh chụp Athena/S3 vào báo cáo |

---

## 3. Tuần 3 (19/12/2026 – 25/12/2026)

| Phần công việc | Công cụ | Nội dung đã hỏi | Kết quả tạo ra | Cách kiểm tra và chỉnh sửa |
| :--- | :--- | :--- | :--- | :--- |
| Hạ tầng & Script Tuần 3 (`week3-automation.yaml`, `lambda_trigger_crawler.py`, `upload_week3_incremental.sh`, `rebuild_all.sh`) | Gemini 4 Neon | Nhờ tạo mẫu CloudFormation cho Lambda trigger Glue Crawler (`LabRole`), CloudWatch Alarm, Dashboard chứa bảng so sánh chi phí CSV vs Parquet và script rebuild Tuần 1–3 | Khung template `infrastructure/week3-automation.yaml`, `scripts/lambda_trigger_crawler.py`, `scripts/upload_week3_incremental.sh`, `scripts/rebuild_all.sh` | Tự deploy thật trên `us-east-1` (`datalake-automation` `CREATE_COMPLETE`), sửa đường dẫn `incremental_staging`, test upload `2` ngày holdout xác nhận Lambda bắt `CrawlerRunningException` (`453.48 ms`, `Errors: 0`), đổi mốc Dashboard sang `1w` (`Q00a`–`Q00f` + biểu đồ Lambda) và Cost Explorer sang `Dec 2026` (`$0.60`) |
| SQL tăng trưởng & Data Quality (`02_week3_incremental_and_dq.sql`, `dqdl_trips_ruleset.dqdl`) | Gemini 4 Neon | Nhờ viết SQL `INSERT INTO` nạp `2` ngày holdout (`2025-01-30`, `2025-01-31`), SQL kiểm lỗi đối chiếu và bộ luật Glue DQDL | File `sql/02_week3_incremental_and_dq.sql` và `sql/dqdl_trips_ruleset.dqdl` | Đối chiếu đủ `20` cột + `TRY_CAST` khớp `00_ctas_parquet.sql`, chạy thật trên Athena (`INSERT INTO` quét `26.659 MiB`, khớp `3,475,204` dòng / `31` ngày) và Glue Data Quality (`69%`, `9/13 PASS`, `4/13 FAIL` — giữ nguyên lỗi thật dữ liệu gốc NYC Taxi) |
| Bảng chi phí & tài liệu Tuần 3 (`generate_cost_comparison_md.py`, `REPORT_WEEK3.md`, `WORKLOG_WEEK3.md`) | Gemini 4 Neon | Nhờ viết script kiểm chứng chi phí từ `benchmark_results.csv`, chuẩn hóa naming `evidence/week1..week3` bằng `git mv` và cấu trúc báo cáo/worklog Tuần 3 | Script `scripts/generate_cost_comparison_md.py` và bố cục báo cáo/worklog Tuần 3 | Chạy script trên `.venv` phát hiện và sửa tổng chi phí `16` câu SQL về đúng `$0.002735`; tự chụp toàn bộ ảnh AWS Console (rõ Account ID, Region, ngày giờ) lưu vào `evidence/week3/` và cập nhật số giờ thực tế (`Hào: 8.5h`, `Nguyên: 8.5h`) |

---

## 4. Tuần 4 (26/12/2026 – 01/01/2027)

| Phần công việc | Công cụ | Nội dung đã hỏi | Kết quả tạo ra | Cách kiểm tra và chỉnh sửa |
| :--- | :--- | :--- | :--- | :--- |
| Rà soát hạ tầng, `cleanup_all.sh`, `architecture_diagram.drawio` & Least-Privilege Review *(Hào – `24110013`)* | Gemini 4 Neon | Nhờ rà soát repo theo yêu cầu Tuần 4 (`P620`), cập nhật nhãn sơ đồ kiến trúc, lập ma trận đối chiếu quyền tối thiểu Athena/Glue/Lambda/KMS trên `LabRole` và viết script `cleanup_all.sh` xóa đúng thứ tự `3` stack CloudFormation + S3 | Script `scripts/cleanup_all.sh`, ma trận Least-Privilege Review `LabRole`, phát hiện lỗi tham số `rebuild_all.sh` trong `README.md` và `4` nhãn chỉnh trên `docs/architecture_diagram.drawio` | Kiểm tra lại thứ tự phụ thuộc `datalake-automation` → `datalake-glue` → empty S3 → `datalake-foundation`, chuẩn hóa LF cho file `.sh`, đối chiếu bảng quyền tối thiểu với policy thực tế trong YAML, tự xuất lại `docs/architecture_diagram.png` từ `draw.io` kiểm tra rõ nhãn và nền trắng (`6b953bc`) |
| SQL kiểm thử `31` ngày, `generate_week4_charts.py`, khung báo cáo Tuần 4 *(Nguyên – `24110040`)* | Gemini 4 Neon | Nhờ viết bộ SQL kiểm thử tổng `31` ngày tương thích `benchmark_athena_week2.py`, script vẽ `3` biểu đồ `matplotlib` và khung `REPORT_WEEK4.md`, `FINAL_REPORT.md` (đủ `9` mục, tích hợp bảng Least-Privilege Review của Hào) | File `sql/03a_week4_sync_uncompressed_31days.sql`, `sql/03_week4_e2e_31days.sql`, `scripts/generate_week4_charts.py`, khung `REPORT_WEEK4.md` và `FINAL_REPORT.md` | Kiểm chứng parser đọc đúng `17/17` truy vấn, chạy thử `generate_week4_charts.py` trong `.venv` trên đủ `31` ngày (`3,475,204` dòng), sửa lỗi chồng nhãn ngày `01-30`/`01-31` và tăng hiển thị chi phí `6` chữ số thập phân; lược bỏ các file phụ trợ không cần thiết khỏi repo (`453d383`) |
| Demo Live hạ tầng, hậu kỳ video `ffmpeg`, Cost Explorer & Tag Audit *(Hào – `27–28/12`)* | Gemini 4 Neon | Nhờ soạn kịch bản demo phần kiến trúc & hạ tầng khớp worklog, hướng dẫn cắt ghép video `ffmpeg` (`≤ 10` phút, cân âm lượng `-16 LUFS`) và lệnh kiểm tra tag trên CloudShell khi Learner Lab chặn Resource Explorer | Kịch bản phân cảnh hạ tầng (`04:58`), script `ffmpeg` cắt khoảng lặng/tạp âm + ghép `1.25x` và lệnh `aws resourcegroupstaggingapi get-resources` | Tự quay live phần kiến trúc/hạ tầng trên AWS Console (`0567-4580-1691`, `us-east-1`), phối hợp cùng Nguyên kiểm tra chất lượng video đầu ra (`Demo_P620_24110013_24110040.mp4`, `09:25`, `39.98 MiB`), chụp Cost Explorer (`$0.77`) và chạy lệnh kiểm tra tag thật trên CloudShell lưu `evidence/week4/` |
| Demo Live phân tích `31` ngày, đối chiếu `Q11` & S3 `processed/` *(Nguyên – `27–28/12`)* | Gemini 4 Neon | Nhờ soạn kịch bản demo phần dữ liệu/Athena/DQDL/biểu đồ khớp worklog và bộ 3 câu SQL dán sẵn (`Q11`, `Q00d`, `Q00f`) để trình diễn trực tiếp trên Athena Console | Kịch bản 4 nhịp phần Nguyên (`04:26` cuối video) và bộ câu lệnh kiểm chứng nhanh trên Athena | Tự chạy live trên Athena (`datalake-analytics-wg`), xác nhận 3 lớp khớp `3,475,204` dòng / `31` ngày (`2.036 s`), đo dung lượng S3 `processed/` (`74.3 MB` SNAPPY / `99.1 MB` NONE), chụp đủ ảnh full màn hình và cập nhật số liệu thật vào báo cáo |

---

## Bảng phân công đóng góp của nhóm *(Bảng chung cả 4 tuần)*

| Sinh viên | Trách nhiệm chính | Tổng số giờ (4 tuần) | Chữ ký |
| :--- | :--- | :---: | :--- |
| Sinh viên 1: Trịnh Văn Phú Hào (`24110013`) | CloudFormation IaC, KMS CMK & S3 Bucket Policy, luồng S3 Event + Lambda + Glue Crawler, CloudWatch, kiểm tra quyền `LabRole`, Cost Explorer & xóa tài nguyên | `31.5h` *(Tuần 1: `8.5h`, Tuần 2: `8.5h`, Tuần 3: `8.5h`, Tuần 4: `6.0h` – chốt `34.0h` sau cleanup)* | |
| Sinh viên 2: Lê Đàm Nguyên (`24110040` – Nhóm trưởng) | Chuẩn bị dữ liệu NYC Taxi theo ngày, chuyển Parquet bằng Athena `DDL + INSERT INTO`, Glue Data Quality & SQL kiểm lỗi, 10+ câu SQL phân tích, đo chi phí, vẽ biểu đồ & đóng gói báo cáo | `31.5h` *(Tuần 1: `8.0h`, Tuần 2: `8.5h`, Tuần 3: `8.5h`, Tuần 4: `6.5h` – chốt `33.5h` sau đóng gói)* | |

Chúng tôi xin cam đoan dự án này là sản phẩm do chính chúng tôi thực hiện trên tài khoản AWS Learner Lab của nhóm, và mọi sự hỗ trợ từ AI cũng như các nguồn tài liệu bên ngoài đều đã được khai báo đầy đủ ở trên.
