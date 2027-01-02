# Báo cáo Tuần 4 – Kiểm thử tổng thể 31 ngày, Báo cáo cuối, Demo & Dọn dẹp tài nguyên

- **Đề tài:** `P620` – Data Lake on S3 with AWS Glue Crawler and Amazon Athena
- **Môn học:** Điện toán đám mây (`261CLCO332779_04UTExMC`) – HK1 (2026 – 2027)
- **Giảng viên hướng dẫn:** ThS. Huỳnh Xuân Phụng
- **Nhóm thực hiện:**
  - Sinh viên 1: Trịnh Văn Phú Hào – MSSV: `24110013`
  - Sinh viên 2: Lê Đàm Nguyên – MSSV: `24110040` (Nhóm trưởng)
- **Thời gian thực hiện Tuần 4:** `26/12/2026 – 01/01/2027`
- **Số giờ thực tế Tuần 4:** Trịnh Văn Phú Hào (`24110013`): **`8.5` giờ** · Lê Đàm Nguyên (`24110040`): **`8.5` giờ**
- **Báo cáo các tuần trước:** [Tuần 1 (`README.md`)](../README.md) · [Tuần 2 (`docs/REPORT_WEEK2.md`)](REPORT_WEEK2.md) · [Tuần 3 (`docs/REPORT_WEEK3.md`)](REPORT_WEEK3.md)
- **Báo cáo tổng kết cuối kỳ:** [`docs/FINAL_REPORT.md`](FINAL_REPORT.md) · [`docs/FINAL_REPORT.docx`](FINAL_REPORT.docx) · [`docs/FINAL_REPORT.pdf`](FINAL_REPORT.pdf) *(đúng chuẩn `15–30` trang, nộp trong `P620_24110013_24110040`)*

---

## 1. Công việc triển khai trong Tuần 4 (tách riêng 2 thành viên)

### 1.1. Trịnh Văn Phú Hào (`24110013` – nhánh `hao` · Hạ tầng, Giám sát & Dọn dẹp)

| Giai đoạn | Nhiệm vụ chính | Sản phẩm & Minh chứng |
| :--- | :--- | :--- |
| **Ngày 1** (`26/12`) | Sửa tham số `rebuild_all.sh` trong [`README.md`](../README.md); cập nhật 4 nhãn trong [`docs/architecture_diagram.drawio`](architecture_diagram.drawio) (`DDL + INSERT INTO Parquet`, `Metrics, Alarms & Cost Dashboard`) và xuất lại [`docs/architecture_diagram.png`](architecture_diagram.png); viết [`scripts/cleanup_all.sh`](../scripts/cleanup_all.sh) (chuẩn LF, xác nhận `DELETE`); rà soát & lập ma trận **Least-Privilege Review** cho `LabRole` (Athena/Glue/Lambda/KMS); khởi tạo `evidence/week4/.gitkeep` và phần Hào trong [`docs/WORKLOG_WEEK4.md`](WORKLOG_WEEK4.md) | `README.md`, `docs/architecture_diagram.drawio`/`.png`, `scripts/cleanup_all.sh`, `evidence/week4/.gitkeep`, commit `6b953bc` |
| **Ngày 2** (`27/12`) | **Quay Demo Live phần kiến trúc & hạ tầng (`04:58`, TRƯỚC khi cleanup):** trình diễn `architecture_diagram.png`, 3 stack CloudFormation + Tag, S3 3 vùng + KMS CMK + Bucket Policy 3 luật Deny, Lambda + CloudWatch Logs (`CrawlerRunningException`), Glue Crawler `31` partitions, CloudWatch Dashboard (`1w`), Alarm (`OK`) và Cost Explorer rồi bấm **End Lab** | Bản quay live phần Hào (`04:58`, ghép vào `Demo_P620_24110013_24110040.mp4`) |
| **Ngày 3** (`28/12`) | Phối hợp cùng Nguyên hậu kỳ cắt ghép video `ffmpeg` (`09:25`, `1.25x`, `-16 LUFS`); xuất **Cost Explorer (`01/12/2026 – 28/12/2026`, `$0.77`)** và đối chiếu Tag qua CloudShell (`resourcegroupstaggingapi`); cập nhật Mục 10 `README.md` & phần Hào trong `WORKLOG_WEEK4.md` / `AI_USAGE_DECLARATION.md` | `evidence/week4/cost_explorer_by_service.png`, `cost_explorer_by_tag.png`, Video `Demo_P620_24110013_24110040.mp4` (`09:25`), `WORKLOG_WEEK4.md`, `README.md`, commit `0c70949` |
| **Ngày 4** (`29/12`) | Chạy `bash scripts/cleanup_all.sh` trên CloudShell (`us-east-1`) xóa sạch 3 stack + S3 bucket; chụp đủ 6 ảnh xác nhận `0` bucket S3, `0` stack dự án, KMS CMK `Pending deletion` (`2027-01-05`) & log CloudShell, bấm **End Lab**; chuẩn hóa phụ lục, sửa link ảnh `FINAL_REPORT.md` & đồng bộ `README.md` | `evidence/week4/cleanup_s3_empty.png`, `cleanup_stacks_deleted.png`, `cleanup_kms_pending.png`, `cleanup_cloudshell_verify.png`, `cleanup_cloudshell_git_sync.png`, `cleanup_cloudshell_run.png`, commit `1916106`, `b1daab6`, `033d5c7` |
| **Ngày 5** (`30/12`) | Hoàn thiện chuẩn trình bày khoa học `FINAL_REPORT.docx`/`.pdf` (bìa HCM-UTE `30/12/2026`, `24` trang), khôi phục đủ bảng AI 3 vế trong `WORKLOG_WEEK4.md`, bổ sung link Video Demo Google Drive, rà soát chéo gói nộp `P620_24110013_24110040` & merge `develop` → `main` | `docs/FINAL_REPORT.docx`/`.pdf`, `docs/WORKLOG_WEEK4.md`, `P620_24110013_24110040/`, commit `8089944`, `d82e265` |

### 1.2. Lê Đàm Nguyên (`24110040` – nhánh `nguyen`, Nhóm trưởng · Dữ liệu, Benchmark 31 ngày, Báo cáo & Đóng gói)

| Giai đoạn | Nhiệm vụ chính | Sản phẩm & Minh chứng |
| :--- | :--- | :--- |
| **Ngày 1** (`26/12`) | Tách riêng [`sql/03a_week4_sync_uncompressed_31days.sql`](../sql/03a_week4_sync_uncompressed_31days.sql) (nạp 2 ngày holdout vào `trips_parquet_uncompressed`) và [`sql/03_week4_e2e_31days.sql`](../sql/03_week4_e2e_31days.sql) (`17` truy vấn `Q00a`–`Q00f`, `Q01`–`Q11`); thêm `matplotlib` vào [`requirements.txt`](../requirements.txt) và viết [`scripts/generate_week4_charts.py`](../scripts/generate_week4_charts.py); biên soạn [`docs/REPORT_WEEK4.md`](REPORT_WEEK4.md) và khung 9 mục [`docs/FINAL_REPORT.md`](FINAL_REPORT.md) (tổng hợp Mục 4.5 Least-Privilege Review từ Hào) | `sql/03a_*`, `sql/03_*`, `requirements.txt`, `scripts/generate_week4_charts.py`, `docs/REPORT_WEEK4.md`, `docs/FINAL_REPORT.md`, commit `453d383` |
| **Ngày 2** (`27/12`) | Chạy `03a_week4_sync_uncompressed_31days.sql` trên Athena đồng bộ `trips_parquet_uncompressed` lên đủ `31` ngày (`3,475,204` dòng) và **quay Demo Live phần phân tích (`04:26`)** (Athena `31` ngày, Parquet, Glue DQDL `69%`, biểu đồ) rồi bấm **End Lab** | Bản quay live phần Nguyên (`04:26`, ghép vào `Demo_P620_24110013_24110040.mp4`) |
| **Ngày 3** (`28/12`) | Chụp đối chiếu 3 lớp `Q11` (`3,475,204` dòng / `31` ngày) & dung lượng S3 `processed/` (`74.3 MB` / `99.1 MB`); chạy `benchmark_athena_week2.py` (`17/17 SUCCEEDED`, `$0.004612`) & `generate_week4_charts.py` xuất CSV và 3 biểu đồ PNG thật; phối hợp cùng Hào kiểm duyệt video `09:25` & cập nhật báo cáo | `evidence/week4/athena_e2e_31days_reconcile.png`, `s3_processed_31days_sizes.png`, `benchmark_results_31days.csv`, `chart_01..03*.png`, Video demo (`09:25`), commit `4126edf` |
| **Ngày 4** (`29/12`) | Rà soát đồng bộ số liệu `31` ngày, bổ sung đủ 6 ảnh cleanup từ Hào vào `REPORT_WEEK4.md` và `FINAL_REPORT.md`; chốt số giờ (`8.5h`/SV, tổng nhóm `67.5h`) trong `WORKLOG_WEEK4.md` & `AI_USAGE_DECLARATION.md`; xuất bản **`FINAL_REPORT.docx`** & **`FINAL_REPORT.pdf`** (`15–30` trang, kèm trang bìa HCM-UTE) | `docs/REPORT_WEEK4.md`, `docs/FINAL_REPORT.md`/`.docx`/`.pdf`, `docs/WORKLOG_WEEK4.md`, `docs/AI_USAGE_DECLARATION.md`, commit `7ba6bef` |
| **Ngày 5** (`30/12`) | Đồng kiểm bản hoàn thiện `FINAL_REPORT.docx`/`.pdf` (`24` trang, bìa HCM-UTE `30/12/2026`), kiểm tra link Video Demo Google Drive, kiểm chứng `0` secrets / `0` placeholders và chốt đóng gói thư mục **`P620_24110013_24110040`** (`8/8` hạng mục) sẵn sàng nộp trước hạn `01/01/2027` | `docs/FINAL_REPORT.docx`/`.pdf`, `P620_24110013_24110040/` (`8/8` hạng mục) |

---

## 2. Hướng dẫn thực thi kiểm thử 31 ngày & dọn dẹp (Tuần 4)

### 2.1. Phần Nguyên — Kiểm thử tổng `31` ngày & vẽ biểu đồ *(Đã hoàn tất `27/12` – `28/12/2026`)*

1. Trên Athena Console (`us-east-1`, Workgroup `datalake-analytics-wg`), chạy **1 lần duy nhất** [`sql/03a_week4_sync_uncompressed_31days.sql`](../sql/03a_week4_sync_uncompressed_31days.sql) và chụp `evidence/week4/athena_e2e_31days_reconcile.png`.
2. Trên S3 Console (`processed/`), đo dung lượng `parquet_uncompressed/` và `parquet_snappy/` (`31` ngày) và chụp `evidence/week4/s3_processed_31days_sizes.png`.
3. Chạy benchmark `17` truy vấn & vẽ 3 biểu đồ PNG (`300 DPI`):
   ```powershell
   .\.venv\Scripts\python.exe scripts/benchmark_athena_week2.py `
     --region us-east-1 `
     --workgroup datalake-analytics-wg `
     --database datalake_nyc_taxi_db `
     --sql-file sql/03_week4_e2e_31days.sql `
     --output-csv evidence/week4/benchmark_results_31days.csv

   .\.venv\Scripts\python.exe scripts/generate_week4_charts.py `
     --benchmark-csv evidence/week4/benchmark_results_31days.csv `
     --storage-csv-mib 351.46 `
     --storage-none-mib 99.1 `
     --storage-snappy-mib 74.3 `
     --storage-note "31 ngày (01/2025)" `
     --output-dir evidence/week4
   ```

### 2.2. Phần Hào — Chụp Cost Explorer & Cleanup tài nguyên *(Đã hoàn tất `28/12` – `29/12/2026`)*

1. **[Đã hoàn tất `28/12`]** Mở **AWS Cost Explorer (`01/12/2026 – 28/12/2026`, `$0.77`)** chụp `evidence/week4/cost_explorer_by_service.png` và chạy `aws resourcegroupstaggingapi get-resources --tag-filters Key=Project,Values=DataLake-S3-Glue-Athena` trên CloudShell chụp `evidence/week4/cost_explorer_by_tag.png`.
2. **[Đã hoàn tất `29/12`]** Chạy script dọn sạch tài nguyên trên AWS CloudShell (`us-east-1`), chụp đủ 6 ảnh xác nhận (`cleanup_s3_empty.png`, `cleanup_stacks_deleted.png`, `cleanup_kms_pending.png`, `cleanup_cloudshell_verify.png`, `cleanup_cloudshell_git_sync.png`, `cleanup_cloudshell_run.png`) rồi bấm **End Lab**:
   ```bash
   bash scripts/cleanup_all.sh datalake-nyc-taxi-24110013-us-east-1 us-east-1
   ```

---

## 3. Kết quả triển khai & Minh chứng Tuần 4 (`evidence/week4/`)

- **Kiểm chứng local (Ngày 1 – `26/12`):**
  - **Hào (`24110013`):** Đã sửa tham số `rebuild_all.sh` trong `README.md`, xuất lại `docs/architecture_diagram.png` (`1537×908 px`, nền trắng đặc, đủ 4 nhãn mới) và kiểm chứng `scripts/cleanup_all.sh` chuẩn `LF` (`0 CRLF`).
  - **Nguyên (`24110040`):** Đã kiểm chứng parser `split_named_queries` đọc đúng `17/17` truy vấn trong `sql/03_week4_e2e_31days.sql` và chạy thử `scripts/generate_week4_charts.py` trong `.venv` trên đủ `31` ngày dữ liệu local (`3,475,204` dòng, `$89.00M` doanh thu).
- **Số liệu AWS Live đã kiểm chứng (`27/12/2026 – 28/12/2026`):**
  - **Đối chiếu 3 lớp `Q11` (`83f1a84d-b9be-4679-9bda-75249abb89d1`):** `raw_csv`, `parquet_uncompressed` và `parquet_snappy` đều khớp 100% **`3,475,204` dòng / `31` ngày** (`Run time: 2.036 s`, `Data scanned: 351.19 MB`, Engine `Athena v3`).
  - **Dung lượng S3 `processed/` (`31` ngày):** `parquet_uncompressed/` **`99.1 MB`** (`60` objects, `-71.80%` so với CSV `351.46 MiB`) · `parquet_snappy/` **`74.3 MB`** (`60` objects, `-78.86%` so với CSV) · tổng `processed/` **`173.4 MB`** (`120` objects).
  - **Tổng chi phí `17` truy vấn `31` ngày (`benchmark_results_31days.csv`):** **`$0.004612`** (`17/17 SUCCEEDED`; `Q00a` CSV full scan `351.192 MiB` / `1,548 ms` → `Q00c` Parquet SNAPPY full scan `12.398 MiB` `-96.47%` / `1,259 ms` → `Q00f` Parquet SNAPPY 1 ngày `0.460 MiB` `-99.87%` / `518 ms`, billed sàn `10.00 MiB` = `$0.000048`).
  - **Tổng chi phí Cost Explorer (`01/12/2026 – 28/12/2026`):** **`$0.77` / `$50.00`** (`1.54%` ngân sách Lab — `KMS $0.56`, `Glue $0.15`, `CloudWatch $0.02`, `Athena $0.02`, `S3 $0.01`, `Lambda/CFN/CloudShell $0.00`). Tag `Project=DataLake-S3-Glue-Athena` và `Owner=24110013-24110040` đã kiểm chứng trên CloudShell (`aws resourcegroupstaggingapi get-resources`) do Learner Lab chặn kích hoạt Cost Allocation Tags.
  - **Video demo live (`≤ 10` phút):** `Demo_P620_24110013_24110040.mp4` — **`09:25`** (`1280×720`, `30 fps`, `39.98 MiB`, `1.25x`, cân âm lượng `-16 LUFS`, cả 2 thành viên cùng xuất hiện webcam & thuyết minh đúng phần worklog: Hào `04:58`, Nguyên `04:26`) — [Link Google Drive](https://drive.google.com/drive/folders/1iFWkEUPjpvZWIEIJQYKI9Gnq-EquiBRR).
  - **Dọn dẹp sạch tài nguyên (`29/12/2026`):** Đã chạy `scripts/cleanup_all.sh` xóa sạch 3 stack dự án (`datalake-automation`, `datalake-glue`, `datalake-foundation`), S3 bucket trống (`0` buckets), KMS CMK `b153dc04-...` chuyển **`PendingDeletion`** (`DeletionDate: 2027-01-05`) — ngừng phát sinh phí ngay lập tức.

| STT | File (trong `evidence/week4/`) | Phụ trách | Nội dung | Link trên GitHub | Trạng thái |
| :---: | :--- | :---: | :--- | :--- | :---: |
| 01 | `athena_e2e_31days_reconcile.png` | **Nguyên** | Athena `Q11` đối chiếu 3 lớp (`raw_csv`, `parquet_uncompressed`, `parquet_snappy`) khớp `3,475,204` dòng / `31` ngày (`2.036 s`, chụp `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/athena_e2e_31days_reconcile.png) | Hoàn tất (`28/12`) |
| 02 | `s3_processed_31days_sizes.png` | **Nguyên** | Dung lượng S3 `processed/` cho `31` ngày: `parquet_snappy/` `74.3 MB` & `parquet_uncompressed/` `99.1 MB` (`173.4 MB` / `120` objects, chụp `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/s3_processed_31days_sizes.png) | Hoàn tất (`28/12`) |
| 03 | `benchmark_results_31days.csv` | **Nguyên** | Kết quả đo `Data scanned`, `Billed`, `Exec ms`, `Est Cost USD` cho `17` câu SQL `31` ngày (`17/17 SUCCEEDED`, tổng `$0.004612`, chạy `28/12`) | [CSV](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/benchmark_results_31days.csv) | Hoàn tất (`28/12`) |
| 04 | `chart_01_storage_and_scan_comparison.png` | **Nguyên** | Biểu đồ so sánh dung lượng S3 (`99.1`/`74.3 MB`) & `Data scanned` (`31` ngày, xuất `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/chart_01_storage_and_scan_comparison.png) | Hoàn tất (`28/12`) |
| 05 | `chart_02_cost_and_latency_comparison.png` | **Nguyên** | Biểu đồ thời gian chạy (`ms`) & `Scanned vs Billed (min 10 MB)` (`31` ngày, xuất `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/chart_02_cost_and_latency_comparison.png) | Hoàn tất (`28/12`) |
| 06 | `chart_03_daily_trips_revenue_31days.png` | **Nguyên** | Biểu đồ xu hướng `31` ngày chuyến đi & doanh thu NYC Taxi (`3,475,204` chuyến, `$89.00M`, xuất `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/chart_03_daily_trips_revenue_31days.png) | Hoàn tất (`28/12`) |
| 07 | `cost_explorer_by_service.png` | **Hào** | AWS Cost Explorer (`01/12/2026 – 28/12/2026`, tổng **`$0.77`**, chụp `28/12`) nhóm theo dịch vụ | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cost_explorer_by_service.png) | Hoàn tất (`28/12`) |
| 08 | `cost_explorer_by_tag.png` | **Hào** | CloudShell `resourcegroupstaggingapi` xác nhận toàn bộ tài nguyên mang đủ tag `Project` & `Owner` (chụp `28/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cost_explorer_by_tag.png) | Hoàn tất (`28/12`) |
| 09 | `cleanup_s3_empty.png` | **Hào** | S3 Console xác nhận `General purpose buckets (0)` — đã xóa sạch bucket dự án (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_s3_empty.png) | Hoàn tất (`29/12`) |
| 10 | `cleanup_stacks_deleted.png` | **Hào** | CloudFormation Console xác nhận `0` stack dự án đang chạy — chỉ còn stack hệ thống mặc định Lab (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_stacks_deleted.png) | Hoàn tất (`29/12`) |
| 11 | `cleanup_kms_pending.png` | **Hào** | KMS Console xác nhận khóa `b153dc04-...` chuyển trạng thái `Pending deletion` (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_kms_pending.png) | Hoàn tất (`29/12`) |
| 12 | `cleanup_cloudshell_verify.png` | **Hào** | CloudShell đối chứng tổng hợp `ListStacks`, `aws s3 ls` trống và `DescribeKey` (`PendingDeletion`, `2027-01-05`) (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_cloudshell_verify.png) | Hoàn tất (`29/12`) |
| 13 | `cleanup_cloudshell_git_sync.png` | **Hào** | CloudShell đồng bộ nhánh `hao` kéo `scripts/cleanup_all.sh` trước khi chạy cleanup (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_cloudshell_git_sync.png) | Hoàn tất (`29/12`) |
| 14 | `cleanup_cloudshell_run.png` | **Hào** | CloudShell xác nhận `DELETE` và thực thi xóa lần lượt 3 stack + toàn bộ object S3 (chụp `29/12`) | [PNG](https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/blob/main/evidence/week4/cleanup_cloudshell_run.png) | Hoàn tất (`29/12`) |

---

## 4. Đóng gói nộp cuối kỳ ([`P620_24110013_24110040/`](../P620_24110013_24110040/)) & Pre-Submission Checklist

Thư mục gói nộp cuối kỳ đã được đóng gói từ các tệp mới nhất trong kho và commit trực tiếp tại [`P620_24110013_24110040/`](../P620_24110013_24110040/) (nhánh `main`: https://github.com/trinhhao-ui/aws-datalake-s3-glue-athena/tree/main/P620_24110013_24110040) để hội đồng kiểm tra ngay. Riêng tệp video `.mp4` (`39.98 MiB`) lưu trên [Google Drive](https://drive.google.com/drive/folders/1iFWkEUPjpvZWIEIJQYKI9Gnq-EquiBRR) và được ghi liên kết trong `P620_24110013_24110040/DEMO_VIDEO_LINK.txt`.

| # | Hạng mục nộp trong `P620_24110013_24110040` | Phụ trách chuẩn bị | Trạng thái |
| :-: | :--- | :---: | :---: |
| 1 | Final Report (`15–30` trang, DOCX/PDF) | **Nguyên** (tổng hợp & xuất DOCX/PDF) · **Hào** (Mục 4.5 & Cost/Cleanup) | Hoàn tất (`FINAL_REPORT.docx` & `FINAL_REPORT.pdf`) |
| 2 | Architecture Diagram (`docs/architecture_diagram.png`) | **Hào** | Hoàn tất (`1537×908 px`, `6b953bc`) |
| 3 | Source Code & IaC Templates (Link GitHub `main` + `README.md`) | **Hào** (IaC/README) · **Nguyên** (SQL/Scripts) | Hoàn tất (đủ mã nguồn, IaC & hướng dẫn deploy/cleanup) |
| 4 | Evidence Folder (`evidence/week1..week4`, rõ Account ID/Region/giờ) | **Hào** (Cost/Tag/6 ảnh Cleanup) · **Nguyên** (Athena/S3/CSV/3 biểu đồ) | Hoàn tất đủ `week1..week4` (`14` tệp `week4`) |
| 5 | Demo Video (`≤ 10` phút, live AWS, cả 2 SV cùng thuyết minh) | **Hào** (`04:58`) · **Nguyên** (`04:26`) | Hoàn tất (`09:25`, `39.98 MiB` — [Google Drive](https://drive.google.com/drive/folders/1iFWkEUPjpvZWIEIJQYKI9Gnq-EquiBRR)) |
| 6 | Weekly Worklogs (`WORKLOG_WEEK1..4.md`, ≥ `8h`/SV/tuần; Tuần 4 kèm mục AI 3 vế) | **Hào** (phần Hào) · **Nguyên** (phần Nguyên) | Hoàn tất (`Hào 34.0h`, `Nguyên 33.5h`, tổng `67.5h`) |
| 7 | AI Usage Declaration (`AI_USAGE_DECLARATION.md` đủ 4 tuần + 3 vế) | **Hào** & **Nguyên** | Hoàn tất đủ 4 tuần + 3 vế + bảng đóng góp |
| 8 | Cost Report & Cleanup Evidence (`cost_explorer_*.png`, `cleanup_*.png`) | **Hào** | Hoàn tất (`$0.77`, Tag Audit & 6 ảnh Cleanup) |

**12 ô Pre-Submission Checklist (Student Guide Section 7):**
- [x] Đáp ứng đủ 4 Expected Products của Đề tài `620` (kể cả Least-Privilege Review Athena/Glue).
- [x] Sơ đồ kiến trúc `.png` đã xuất lại khớp 100% hạ tầng thực tế.
- [x] Toàn bộ triển khai trên `us-east-1`, dùng `LabRole`, tuân thủ giới hạn Learner Lab.
- [x] Toàn bộ ảnh `evidence/week1..week4` rõ Account ID, Region, ngày giờ, không cắt sửa.
- [x] Code/YAML/SQL & `README.md` trên Git, không dính credentials/key.
- [x] Đủ ảnh Cost Explorer (Service & Tag) và 6 ảnh xác nhận xóa sạch 3 stack + S3 + KMS `Pending deletion`.
- [x] Đủ kết quả kiểm thử tổng `31` ngày (`17/17 SUCCEEDED`, `$0.004612`), 3 biểu đồ PNG và minh chứng CloudWatch.
- [x] Video demo `≤ 10` phút, chạy live AWS, cả 2 SV cùng thuyết minh (`Demo_P620_24110013_24110040.mp4`, `09:25`, [Google Drive](https://drive.google.com/drive/folders/1iFWkEUPjpvZWIEIJQYKI9Gnq-EquiBRR)).
- [x] Đủ 4 tuần worklog (`WORKLOG_WEEK1..4.md`, `≥ 8h`/SV/tuần, tổng `67.5h ≥ 64h`; Tuần 4 có đủ mục AI hỗ trợ 3 vế `PROMPT em gửi` / `AI TẠO RA` / `SV ĐÃ SỬA`).
- [x] Hoàn thiện `AI_USAGE_DECLARATION.md` đủ 4 tuần + 3 vế; cả 2 SV giải thích được mọi phần có sử dụng AI.
- [x] Cả 2 SV đã rà soát toàn bộ `FINAL_REPORT` và sẵn sàng vấn đáp **Authorship Check**.
- [x] Thư mục nộp đặt đúng tên **[`P620_24110013_24110040/`](../P620_24110013_24110040/)** và đã commit trực tiếp lên nhánh `main` của GitHub (kèm `DEMO_VIDEO_LINK.txt` trỏ Google Drive).

---

## 5. Nhật ký Công việc & Khai báo AI Tuần 4

- **Nhật ký Công việc Tuần 4 (Phụ lục A):** [`docs/WORKLOG_WEEK4.md`](WORKLOG_WEEK4.md)
- **Bản khai báo Sử dụng AI (Phụ lục B):** [`docs/AI_USAGE_DECLARATION.md`](AI_USAGE_DECLARATION.md)
