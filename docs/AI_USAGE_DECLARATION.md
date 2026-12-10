# Phụ lục B – Bản khai báo Sử dụng AI (Cập nhật đến Tuần 1)

| Phần công việc | Công cụ AI | Nội dung đã hỏi / Mục đích sử dụng | Cách kiểm tra và điều chỉnh kết quả |
| :--- | :--- | :--- | :--- |
| Sơ đồ kiến trúc (`docs/architecture_diagram.drawio`) | Gemini | Tham khảo cách bố trí các khối dịch vụ Serverless Data Lake và tạo khung XML cho draw.io | Mở lại trên `app.diagrams.net` để kiểm tra bố cục, chỉnh lại tên tài nguyên và các giới hạn theo đúng quy định AWS Learner Lab (`us-east-1`, `LabRole`, `< 5 GB`) |
| Template hạ tầng `week1-foundation.yaml` & script `verify_week1_security.sh` | Gemini | Nhờ gợi ý cú pháp CloudFormation cho KMS Key Policy, S3 Bucket Policy chặn upload không mã hóa và Athena Workgroup | Tự đọc lại từng rule IAM/S3, bổ sung điều kiện kiểm tra đúng ARN khóa CMK (`DenyWrongKmsKeyUploads`), bật `BucketOwnerEnforced` và rule xóa file tạm `athena-results/` sau 14 ngày |
| Script tách dữ liệu (`scripts/prepare_nyc_taxi_data.py`) | Gemini | Hỗ trợ viết code Python đọc file Parquet của NYC Taxi và xuất ra các thư mục CSV theo ngày `dt=YYYY-MM-DD/` | Kiểm tra lại code, ép kiểu `Int64` cho các cột ID/số lượng khách để không bị ra số thực `1.0` khi ghi CSV, xử lý dấu phẩy trong `taxi_zone_lookup.csv` |
| Tài liệu kế hoạch Tuần 1 & `README.md` | Gemini | Gợi ý dàn ý báo cáo theo mẫu hướng dẫn của môn học | Viết lại nội dung ngắn gọn theo đúng thực tế của nhóm, kiểm tra thống nhất thông tin thành viên và chỉ ghi nhận những phần đã chuẩn bị xong ở Tuần 1 |

---

## Bảng phân công đóng góp của nhóm

| Sinh viên | Trách nhiệm chính | Tổng số giờ (4 tuần) | Chữ ký |
| :--- | :--- | :---: | :--- |
| Sinh viên 1: Trịnh Văn Phú Hào (`24110013`) | Viết CloudFormation IaC, cấu hình KMS CMK & S3 Bucket Policy, triển khai S3 Event + Lambda + Glue Crawler, thiết lập CloudWatch, rà soát quyền `LabRole`, tổng hợp Cost Explorer & dọn dẹp tài nguyên | *(Cập nhật ở Tuần 4)* | |
| Sinh viên 2: Lê Đàm Nguyên (`24110040` – Nhóm trưởng) | Chuẩn bị dữ liệu phân vùng NYC Taxi, chuyển đổi Parquet bằng Athena `CTAS` / `INSERT INTO`, kiểm tra chất lượng dữ liệu (Glue Data Quality & SQL), viết 10+ câu truy vấn SQL, đo chi phí scan và vẽ biểu đồ tổng hợp | *(Cập nhật ở Tuần 4)* | |

Chúng tôi xin cam đoan dự án này là sản phẩm do chính chúng tôi thực hiện trên tài khoản AWS Learner Lab của nhóm, và mọi sự hỗ trợ từ AI cũng như các nguồn tài liệu bên ngoài đều đã được khai báo đầy đủ ở trên.
