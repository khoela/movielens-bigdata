﻿<!-- HANDOVER_CP5 -->
# Hệ thống gợi ý phim MovieLens 25M

**Trạng thái: đã hoàn thành 5/7 checkpoint.**
Cập nhật bàn giao: 18/12/2026.

Hiện đã hoàn thành nền tảng dữ liệu (CP1–CP3), benchmark tối ưu Spark E01 (CP4), và **kiến trúc lưu trữ Medallion 4 tầng Bronze–Silver–Gold–Serving kèm benchmark CSV vs Parquet & kiểm chứng rerun (CP5)** trên đầy đủ **25.000.095 ratings** và **62.423 movies**.
Streaming (Buổi 13), ALS, Top-10 cá nhân hóa, API và dashboard là các phần triển khai tiếp.

## 1. Phần đã hoàn thành

| Checkpoint | Kết quả |
| --- | --- |
| CP1 | Xác định bài toán, dữ liệu MovieLens 25M và mục tiêu hệ thống gợi ý phim |
| CP2 | Ingest ZIP, raw snapshot, manifest, checksum, kiểm đếm và kiểm tra ingestion rerun |
| CP3 | Explicit schema, quality, dedup, uniqueness, UTC, left join, Parquet, movie_stats và processing rerun PASS |
| CP4 | Benchmark baseline/after, warm-up và 3 measured runs mỗi cấu hình; tối ưu E01; correctness PASS; KEEP E01 |
| **CP5** | **Kiến trúc 4 tầng Bronze (raw bất biến) → Silver (Parquet Snappy, `partitionBy(rating_year)`) → Gold (3 bảng KPI) → Serving (Spark SQL CLI); benchmark CSV vs Parquet Flat vs Parquet Partitioned (giảm 82.99% dung lượng, speedup 12.56× trên Silver; Gold serving 0.177s); Quality Gate & RERUN PASS** |

## 2. Kết quả Checkpoint 5 (Storage & Serving — FULL 25M)

- **Pipeline CP4 được đóng băng (freeze):** `src/pipeline.py` và `src/benchmark_pipeline.py` giữ nguyên không thay đổi từ commit `13ed66c`.
- **Input snapshot (Bronze bất biến):** `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z` (681,299,086 bytes; xác minh SHA-256 trước và sau chạy).
- **Môi trường đo:** Intel Core i5-13420H (8C/12T), 8 GB RAM, Windows 11, Python 3.11.17, Java 17.0.18, PySpark 3.5.7, Spark `local[2]`, UTC, `shuffle_partitions=200`, `AQE=true`.

### 2.1. Tầng lưu trữ & dung lượng thực tế (`output/checkpoint5/run_20261021T112109411641Z/`)

| Tầng / Bảng | Bố cục & Partition | Grain | Số dòng | Files | Dung lượng |
| --- | --- | --- | ---: | ---: | ---: |
| `silver/ratings_clean` | Parquet Snappy · `partitionBy(rating_year)` | 1 rating `(userId, movieId)` | 25,000,095 | 25 | 355.25 MB |
| `silver/movies_clean` | Parquet Snappy · Unpartitioned | 1 phim `movieId` | 62,423 | 1 | 1.55 MB |
| `silver/ratings_enriched` | Parquet Snappy · `partitionBy(rating_year)` | 1 rating kèm metadata | 25,000,095 | 25 | 440.93 MB |
| `gold/movie_kpi` | Parquet Snappy · Unpartitioned | 1 phim `movieId` | 59,047 | 1 | 2.02 MB |
| `gold/yearly_movie_kpi` | Parquet Snappy · Unpartitioned | 1 năm × 1 phim `(rating_year, movieId)` | 323,737 | 2 | 9.93 MB |
| `gold/yearly_summary` | Parquet Snappy · Unpartitioned | 1 năm `rating_year` | 25 | 1 | 2.3 KB |

### 2.2. Benchmark công bằng trên 25.000.095 dòng Silver (truy vấn Q1: Top 10 phim năm 2019, ≥ 500 ratings)

| Phương án | Dung lượng (MB) | Files | Run 1 / 2 / 3 (s) | Median (s) | Tiết kiệm vs CSV | Speedup vs CSV |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| **CSV (flat, none)** | 2,592.92 MB | 8 | 44.87 / 37.34 / 34.49 | **37.344 s** | 0.00% | 1.00× |
| **Parquet (flat, snappy)** | 581.17 MB | 8 | 7.46 / 4.83 / 7.03 | **7.030 s** | **−77.59%** | **5.31×** |
| **Parquet (partitioned `rating_year`)** | 440.93 MB | 25 | 2.82 / 2.97 / 2.99 | **2.974 s** | **−82.99%** | **12.56×** *(2.36× vs Flat)* |
| *Gold Serving (`yearly_movie_kpi`, ref)* | *9.93 MB* | *2* | *0.25 / 0.12 / 0.18* | ***0.177 s*** | *(−99.62%)* | *(210.61× vs CSV)* |

*Lưu ý giới hạn:* Đo trên Spark `local[2]` (không đại diện cluster), 1 warm-up + 3 vòng luân phiên, `clearCache()` mỗi lượt, không xóa OS page cache; CSV không nén so với Parquet Snappy là so sánh cấu hình thực tế (không cô lập riêng định dạng vs codec).

### 2.3. Correctness & Rerun CP5
- **Quality Gate:** `bronze_immutable = true`; `input = accepted + rejected + exact_dups` khớp 100%; `0` null bắt buộc; `0` trùng khóa; tổng `rating_count = 25,000,095` và `rating_sum = 88,346,697.0` khớp tuyệt đối giữa Silver và cả 3 bảng Gold; cross-Gold anti-double-count PASS; `gold/movie_kpi` khớp nguyên SHA-256 CP3/CP4 (`15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb`).
- **Serving Verification:** Cả 3 truy vấn nghiệp vụ Q1, Q2, Q3 đạt `EXACT_MATCH` khi đối chiếu trực tiếp với Silver.
- **Rerun Check:** 2 lần chạy độc lập (`328.394s` và `324.215s`, mode `overwrite`) cho **RERUN PASS** — 7/7 mã băm SHA-256 logic và số dòng khớp tuyệt đối, không nhân đôi dữ liệu.

### 2.4. Lệnh chạy nhanh Checkpoint 5

Xem hướng dẫn chi tiết và kịch bản demo 2 phút tại [docs/huong_dan_checkpoint5.md](docs/huong_dan_checkpoint5.md):

```powershell
conda activate movielens
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$snapshot = "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z"

# 1. Build Silver & Gold (chạy 2 lần cùng snapshot để kiểm tra RERUN PASS)
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50

# 2. Chạy truy vấn Serving trên Gold (demo nhanh ~5-10s; thêm --verify-against-silver để đối chiếu)
python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10 --verify-against-silver --save-evidence

# 3. Chạy benchmark công bằng CSV vs Parquet Flat vs Parquet Partitioned
python src\benchmark_storage.py --year 2019 --min-year-ratings 500 --top-k 10 --rounds 3 --flat-partitions 8
```

### 2.5. Các file chính của Checkpoint 5

| Thành phần | Đường dẫn |
| --- | --- |
| Storage pipeline (Bronze → Silver → Gold + Quality/Rerun) | `src/storage_pipeline.py` |
| Serving CLI (Spark SQL trên Gold + verify vs Silver) | `src/serve_query.py` |
| Storage benchmark runner (CSV vs Parquet) | `src/benchmark_storage.py` |
| Báo cáo Checkpoint 5 | `reports/checkpoint5.md` |
| Nội dung 6 slide + kịch bản pitch + 5 câu phản biện | `reports/slides_checkpoint5.md` |
| Slide trình chiếu PowerPoint (6 slide theo template mẫu) | `reports/BigData_DoAn5_Checkpoint5_Report_Nhom5.pptx` |
| Log benchmark lưu trữ | `reports/benchmark_storage.csv` |
| Hướng dẫn tái lập & demo 2 phút | `docs/huong_dan_checkpoint5.md` |
| Evidence FULL CP5 (JSON, CSV, schemas, layout, plans) | `docs/evidence/checkpoint5/run_20261021T112109411641Z/` |

---

<!-- HANDOVER_CP4 -->
## Bàn giao từ Checkpoint 4 (giữ nguyên làm mốc đối chiếu)

Môi trường đã dùng cho FULL benchmark CP4: Python 3.11.17, Java 17.0.18,
PySpark 3.5.7, Windows, Spark local[2], UTC.

1. Clone repository và mở terminal tại thư mục gốc.
2. Tạo hoặc sử dụng môi trường Python 3.11; cài dependency bằng `python -m pip install -r requirements.txt`.
3. Kiểm tra `java -version` và `python -c "import pyspark; print(pyspark.__version__)"`.
4. Đọc `docs/huong_dan_checkpoint3.md` để chuẩn bị dữ liệu và chạy pipeline.
5. Đọc `docs/huong_dan_checkpoint4.md` để hiểu công cụ benchmark và cách lưu evidence.

Dữ liệu nguồn: https://files.grouplens.org/datasets/movielens/ml-25m.zip

Đặt ZIP tại `incoming/ml-25m.zip`, chạy `python src/ingest_movielens.py`
để tạo raw snapshot cùng manifest. Sau đó chạy
`python src/pipeline.py --snapshot "<duong_dan_snapshot>"`.
Chạy lại đúng snapshot và cấu hình để kiểm tra RERUN PASS.

Raw data, ZIP, Parquet và event logs lớn được tạo trên máy từng thành viên;
không nằm trong repository.

## 3. Các file cần biết

| Thành phần | Đường dẫn |
| --- | --- |
| Ingestion | `src/ingest_movielens.py` |
| Pipeline hiện tại, đã áp dụng E01 | `src/pipeline.py` |
| Quality và digest helpers | `src/quality_report.py` |
| Công cụ benchmark | `src/benchmark_pipeline.py` |
| Dependency Python | `requirements.txt` |
| Báo cáo mốc CP3 | `reports/checkpoint3.md` |
| Số đo các lượt benchmark | `reports/benchmark.csv` |
| Execution plans trước/sau | `reports/explain-before.txt`, `reports/explain-after.txt` |
| Evidence FULL CP4 | `docs/evidence/checkpoint4/` |

Output nằm tại `output/checkpoint3/<snapshot_name>/`, gồm:
`clean_ratings`, `clean_movies`, `ratings_enriched`, `movie_stats`,
các bảng rejected và unmatched. Mỗi bảng là một thư mục Parquet.

Thành viên làm ALS bắt đầu từ `clean_ratings`:
`userId`, `movieId`, `rating`, `timestamp`, `rating_ts_utc`, `rating_year`.

`movie_stats` là thống kê chung theo phim; chưa phải gợi ý cá nhân hóa.
CSV preview chỉ là một phần kết quả, không thay thế toàn bảng Parquet.

## 4. Kết quả đã kiểm chứng

FULL input: 25,000,095 ratings và 62,423 movies.
Invalid, duplicate key groups và unmatched đều bằng 0.
Movie_stats có 59,047 phim; tổng rating_count là 25,000,095.
Có 13,176 phim đạt ngưỡng ít nhất 50 ratings.

| CP4 | Baseline | After E01 |
| --- | ---: | ---: |
| Measured runs | 3 | 3 |
| Warm-up, loại khỏi median | 1 | 1 |
| Median runtime | 635.156 giây | 191.333 giây |

Baseline batch: `baseline_20261119T034316325631Z`.
After batch: `after_20261120T092850503930Z`.

E01 thay `countDistinct(userId)` bằng `count(*)` sau khi đã kiểm tra
userId non-null, unique `(userId,movieId)` và join không nhân dòng.
Phải giữ các kiểm tra này để bảo vệ tính tương đương.

Aggregation giảm từ 2 xuống 1 Exchange, shuffle write giảm khoảng 98.22%,
disk spill tại aggregation về 0 và kết quả giữ nguyên.
Toàn pipeline vẫn còn disk spill.

Median runtime giữa hai batch giảm 69.88%, tương ứng speedup quan sát 3.32 lần.
Hai batch đo ở hai ngày khác nhau; các stage không đổi cũng chạy nhanh hơn.
Vì vậy chưa thể quy toàn bộ mức giảm runtime cho riêng E01.

Code hiện tại đã áp dụng E01. Chạy benchmark với nhãn baseline bây giờ
sẽ tạo baseline mới cho thí nghiệm tiếp theo, không tự tái tạo bản trước E01.

## 5. Công việc còn lại

- Storage: chốt brief tiếp theo, tổ chức các tầng dữ liệu, schema,
  version, partition và nơi lưu artifact lớn theo workload thực tế.
- Chuẩn bị mô hình: chia train/validation/test, chống leakage,
  xử lý user/item chưa xuất hiện trong train và thống nhất cách đánh giá.
- ALS: xây dựng baseline đối chứng, huấn luyện, chọn tham số bằng validation,
  đánh giá RMSE, Recall@10 và coverage trên test.
- Recommendation: sinh Top-10 theo user, loại phim đã xem,
  xử lý cold-start và fallback; lưu ranking cùng model/data version.
- API/dashboard: phục vụ ranking tính trước, hiển thị metadata và metrics,
  xử lý input không hợp lệ và user mới.
- Nghiệm thu: kiểm thử toàn luồng, tái lập cùng data/seed/config,
  đo mục tiêu P95 Top-10 <= 2 giây trên 100 request API,
  hoàn thiện báo cáo và demo.

Chưa có brief chính thức CP5–7 trong bộ tài liệu hiện tại.
Nhóm cần đối chiếu yêu cầu của thầy trước khi phân các đầu việc trên
vào từng checkpoint và chốt người phụ trách/deadline.

---

Phần bên dưới giữ hướng dẫn chi tiết tại mốc CP3.
Trạng thái hiện tại và thay đổi E01 được mô tả ở phần bàn giao phía trên.

## Tài liệu chi tiết tại mốc Checkpoint 3

Dự án sử dụng MovieLens 25M và PySpark để xây dựng nền tảng dữ liệu cho hệ thống
gợi ý phim. Hiện đã hoàn thành ingestion/raw storage ở Checkpoint 2 và pipeline
xử lý Spark ở Checkpoint 3.

**Trạng thái đã kiểm chứng:** full MovieLens 25M, pipeline **SUCCESS**, rerun **PASS**.
Kết quả được ghi nhận trên máy Windows thực hiện dự án ngày 13/11/2026.

- [Báo cáo Checkpoint 3](reports/checkpoint3.md).
- [Summary và kết quả rerun](docs/evidence/checkpoint3/run_20261021T112109411641Z/summary.json).
- [Quality metrics](docs/evidence/checkpoint3/run_20261021T112109411641Z/quality.json).
- [Execution plan của join](docs/evidence/checkpoint3/run_20261021T112109411641Z/explain_join.txt).
- [Execution plan của aggregation](docs/evidence/checkpoint3/run_20261021T112109411641Z/explain_aggregation.txt).

## 1. Phạm vi đã triển khai

| Giai đoạn | Kết quả |
| --- | --- |
| Checkpoint 2 | Kiểm tra môi trường; ingestion từ ZIP; raw snapshot theo ngày/run_id; manifest; SHA-256; Spark đọc/đếm; kiểm tra ingestion rerun |
| Checkpoint 3 | Explicit schema; null/invalid checks; exact dedup; trim metadata; thời gian UTC; kiểm tra business key; join; aggregation; Parquet; quality/baseline/rerun evidence |
| Phát triển tiếp | Spark ALS, đánh giá mô hình, API và dashboard |

Nhóm đã chạy toàn bộ **25.000.095 ratings** và **62.423 phim**. Việc hoàn thành
pipeline xử lý chưa đồng nghĩa đã hoàn thành mô hình gợi ý cá nhân hóa.

## 2. Kiến trúc hiện tại

| Bước | Thành phần | Vai trò |
| --- | --- | --- |
| 1 | GroupLens MovieLens ZIP | Nguồn dữ liệu |
| 2 | Python ingestion | Trích xuất; tạo raw snapshot và manifest |
| 3 | Raw CSV + SHA-256 | Bảo toàn và kiểm tra input |
| 4 | Spark read + transformations | Schema, quality, cleaning, dedup, UTC và rating_year |
| 5 | Left join theo movieId | Bổ sung metadata, đo matched/unmatched, đối soát số dòng |
| 6 | Aggregation theo phim | rating_count, avg_rating, user_count |
| 7 | Parquet + CSV preview + evidence | Output, quality report, execution plans và baseline |

Spark chạy **local[2]**, dữ liệu lưu trên local filesystem. Hiện chưa triển khai
cluster nhiều máy hoặc HDFS. Mỗi lần xử lý chỉ chọn một snapshot raw để tránh
đếm trùng các bản sao tạo bởi ingestion rerun.

## 3. Môi trường và cài đặt


### 3.1. Cấu hình sử dụng

| Thành phần | Phiên bản hoặc chế độ |
| --- | --- |
| Python | 3.11 |
| Java | OpenJDK 17 |
| PySpark | 3.5.7 |
| Quản lý môi trường | Conda, môi trường `movielens` |
| Terminal | PowerShell trên Windows |
| Spark execution mode | `local[2]` |

Phiên bản thực tế được lưu trong log môi trường.

### 3.2. Tạo và kích hoạt môi trường

Máy cần có Conda. Nếu môi trường `movielens` chưa tồn tại, tạo bằng lệnh:

```powershell
conda create -n movielens --override-channels -c conda-forge python=3.11 openjdk=17 pip -y
```

Kích hoạt môi trường trong cửa sổ PowerShell đang dùng:

```powershell
conda activate movielens
```

Kiểm tra Python và Java:

```powershell
python --version
java -version
```

Kết quả cần tương ứng với Python 3.11 và Java 17.

### 3.3. Chọn Java trong môi trường Conda nếu cần

Nếu PowerShell vẫn nhận một Java khác, tìm `java.exe` trong môi trường Conda đang kích hoạt:

```powershell
$javaExe = Get-ChildItem "$env:CONDA_PREFIX" -Filter java.exe -Recurse |
    Where-Object { $_.Directory.Name -eq "bin" } |
    Select-Object -First 1

if ($null -eq $javaExe) {
    throw "Khong tim thay Java trong moi truong Conda dang kich hoat."
}

$env:JAVA_HOME = $javaExe.Directory.Parent.FullName
$env:Path = "$env:JAVA_HOME\bin;$env:Path"

java -version
```

Các thiết lập trên áp dụng cho cửa sổ PowerShell hiện tại. Khi mở cửa sổ mới, kích hoạt lại môi trường và kiểm tra phiên bản Java trước khi chạy Spark.

### 3.4. Cài thư viện dự án

Chuyển đến thư mục gốc của repo, nơi chứa `requirements.txt`, rồi chạy:

```powershell
python -m pip install -r requirements.txt
```

Trong môi trường Conda này, sử dụng lệnh `python`; không cần tạo thêm `.venv`.


### 3.5. Ghi Parquet trên Windows

Bản PySpark 3.5.7 của dự án sử dụng Hadoop client 3.3.4. Khi dùng filesystem mặc
định trên Windows, cần cấu hình native Hadoop tương thích cho thao tác ghi file.
Trong lần chạy đã báo cáo, winutils.exe và hadoop.dll được đặt tại C:\hadoop\bin.
Xem [hướng dẫn Apache Hadoop cho Windows](https://cwiki.apache.org/confluence/spaces/HADOOP2/pages/120730292/WindowsProblems).

Sau khi chuẩn bị các binaries tương thích, chạy trong PowerShell đang dùng:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
Test-Path "$env:HADOOP_HOME\bin\winutils.exe"
Test-Path "$env:HADOOP_HOME\bin\hadoop.dll"
```

Hai kiểm tra cần trả về True. Có thể thử ghi và đọc ba dòng trước full run:

```powershell
python -c "from pyspark.sql import SparkSession; s=SparkSession.builder.master('local[2]').appName('ParquetCheck').getOrCreate(); p='output/_parquet_test'; s.range(3).write.mode('overwrite').parquet(p); assert s.read.parquet(p).count()==3; print('PARQUET CHECK: PASS'); s.stop()"
```

Các biến môi trường trên chỉ áp dụng cho terminal hiện tại. Khi mở cửa sổ mới,
kích hoạt lại Conda, kiểm tra Java và cấu hình Hadoop nếu chưa được lưu sẵn.
Spark đọc CSV thành công chưa tự chứng minh thao tác ghi Parquet đã hoạt động.

## 4. Nguồn dữ liệu


- **Dataset:** MovieLens 25M.
- **Đơn vị phát hành:** GroupLens, University of Minnesota.
- **Nhãn snapshot:** `ml-25m`.
- **Trang nguồn:** [MovieLens 25M](https://grouplens.org/datasets/movielens/25m/).
- **Tệp tải về:** [ml-25m.zip](https://files.grouplens.org/datasets/movielens/ml-25m.zip).
- **README nguồn:** [MovieLens 25M README](https://files.grouplens.org/datasets/movielens/ml-25m-README.html).

Tạo các thư mục local nếu chưa có:

```powershell
New-Item -ItemType Directory -Force -Path "incoming","data/raw","data/sample","metadata","logs","docs/evidence"
```

Tải ZIP và đặt tại:

```text
incoming/ml-25m.zip
```

Bước tải ZIP hiện được thực hiện thủ công. Script ingestion đọc ZIP đã có trên máy.

### Các file được sử dụng

| File | Cột dữ liệu | Mục đích |
| --- | --- | --- |
| `ratings.csv` | `userId`, `movieId`, `rating`, `timestamp` | Lịch sử đánh giá phim |
| `movies.csv` | `movieId`, `title`, `genres` | Danh mục và thông tin phim |
| `README.txt` | Tài liệu đi kèm dataset | Mô tả dữ liệu, điều kiện sử dụng và cách trích dẫn |

Điều kiện sử dụng và cách trích dẫn cần được xem trong README nguồn. Thông tin nguồn của dự án được ghi tại `metadata/source_info.txt`.

So với đề xuất ban đầu ghi kênh Kaggle, checkpoint này lấy snapshot trực tiếp từ GroupLens.


## 5. Cấu trúc thư mục và chương trình

| Đường dẫn | Nội dung |
| --- | --- |
| incoming/ | ZIP nguồn trên máy local |
| data/raw/ | Raw snapshot theo ingest_date và run_id |
| data/sample/ | Sample đọc thử của Checkpoint 2 |
| src/ | Chương trình ingestion, kiểm tra và processing |
| metadata/ | Thông tin nguồn |
| logs/ | Log vận hành local |
| output/checkpoint3/ | Full output Parquet, giữ local |
| docs/evidence/ | Evidence chọn lọc của các checkpoint |
| reports/checkpoint3.md | Báo cáo pipeline và baseline |

| Chương trình | Vai trò |
| --- | --- |
| src/env_check.py | Khởi động Spark và đếm thử một triệu dòng |
| src/ingest_movielens.py | Trích xuất ZIP, tạo snapshot và manifest |
| src/kiem_tra_raw.py | Đọc schema/sample và đối soát số dòng raw |
| src/kiem_tra_manifest.py | Kiểm tra kích thước và SHA-256 |
| src/kiem_tra_chay_lai.py | So sánh ba snapshot ingestion mới nhất |
| src/tao_sample.py | Lấy tối đa 100 record đầu của mỗi CSV |
| src/pipeline.py | Entry point raw đến Parquet và thống kê theo phim |
| src/quality_report.py | Quality metrics, schema, explain, preview và digest |

Git lưu code, dependencies, tài liệu và evidence nhỏ. ZIP nguồn, full raw,
full Parquet và log vận hành giữ local, cần được loại trừ trong .gitignore.
Sau khi clone, người chạy phải tải/ingest dữ liệu; raw đầy đủ không nằm trong repo.

## 6. Các bước chạy

Chạy từ thư mục gốc của repo, trong môi trường Conda movielens.

### 6.1. Chuẩn bị raw từ Checkpoint 2

```powershell
conda activate movielens
python src/env_check.py
python src/ingest_movielens.py
python src/kiem_tra_manifest.py
python src/kiem_tra_raw.py
```

Đảm bảo incoming/ml-25m.zip tồn tại trước ingestion. Các bước cần đạt
ENV CHECK: PASS, MANIFEST CHECK: PASS và RAW CHECK: PASS.
Nếu đã có snapshot hợp lệ thì có thể dùng lại cho processing.

Checkpoint 2 có thêm hai phép kiểm tra độc lập:

```powershell
python src/kiem_tra_chay_lai.py
python src/tao_sample.py
```

Kiểm tra ingestion rerun cần ít nhất ba snapshot. Pipeline Checkpoint 3 chỉ cần
một snapshot hợp lệ, không bắt buộc ingest ba lần để bắt đầu processing.

### 6.2. Chạy pipeline Checkpoint 3

Chọn snapshot mới nhất có manifest:

```powershell
$cp3Manifest = Get-ChildItem ".\data\raw\movielens25m\ingest_date=*\run_*\manifest.json" |
    Sort-Object FullName |
    Select-Object -Last 1

if ($null -eq $cp3Manifest) {
    throw "Chua co raw snapshot. Hay chay ingestion truoc."
}

$cp3Snapshot = $cp3Manifest.Directory.FullName
python src/pipeline.py --snapshot "$cp3Snapshot" --min-ratings 50
```

Một lệnh python là entry point cho toàn bộ processing. Mặc định pipeline đối
soát input full MovieLens 25M và SHA-256 trong manifest. --demo chỉ dành cho dữ
liệu thử nhỏ, không dùng làm evidence full dataset.

Snapshot dùng trong báo cáo đã có trên máy thực hiện dự án có thể chạy bằng:

```powershell
python src/pipeline.py --snapshot "data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z" --min-ratings 50
```

Nếu clone và ingest mới, run_id sẽ khác; dùng path thực tế của lần ingest đó.
Chỉ dùng lần chạy có [SUCCESS] và summary.json chứa status=success để báo cáo.

### 6.3. Kiểm tra processing rerun

Sau lần đầu thành công, có thể giữ lại summary để đối chiếu baseline:

```powershell
$cp3Evidence = Join-Path ".\docs\evidence\checkpoint3" (Split-Path "$cp3Snapshot" -Leaf)
Copy-Item "$cp3Evidence\summary.json" "$cp3Evidence\summary_first_run.json"
```

Giữ cố định cp3Snapshot và chạy lại:

```powershell
python src/pipeline.py --snapshot "$cp3Snapshot" --min-ratings 50
```

Output được overwrite trong thư mục snapshot. Với cùng input/config/code/environment,
pipeline so sánh quality counts và digest movie_stats; cần có [RERUN] PASS.
Đây là phép kiểm tra khác với ingestion rerun của Checkpoint 2.

## 7. Transformations và chất lượng dữ liệu

- Filter: ID dương; rating thuộc 0.5, 1.0, ..., 5.0; timestamp > 0 và không vượt
  thời điểm ingest; title/genres không trống. Parse errors và invalid được cách ly.
- Dedup: loại record trùng hoàn toàn trên các cột nghiệp vụ. Nếu còn nhiều record
  khác nội dung cùng business key, dừng để xử lý xung đột có chủ đích.
- Trim: chuẩn hóa khoảng trắng đầu/cuối title và genres.
- Derive: đổi Unix giây sang UTC, tạo rating_ts_utc và rating_year.

Grain ratings là một người dùng đánh giá một phim, business key mong đợi là
(userId, movieId). Grain movies là một phim, key movieId phải unique.

| Dataset | Input rows | Invalid | Exact duplicates removed | Clean rows |
| --- | ---: | ---: | ---: | ---: |
| ratings | 25.000.095 | 0 | 0 | 25.000.095 |
| movies | 62.423 | 0 | 0 | 62.423 |

Các kiểm tra null bắt buộc và parse_error cũng bằng 0 trong lần chạy được báo cáo.
Không phát hiện vi phạm theo các quy tắc đã áp dụng; số dòng giữ nguyên vẫn cho
phép transformations chuẩn hóa kiểu dữ liệu và tạo các cột thời gian.

## 8. Join, aggregation và output

Left join ratings với movies theo movieId, quan hệ many-to-one. Enriched giữ
cờ has_metadata; unmatched được lưu riêng; KPI chỉ sử dụng matched ratings.

| Chỉ số | Kết quả |
| --- | ---: |
| Ratings trước join | 25.000.095 |
| Movies trước join | 62.423 |
| Sau join | 25.000.095 |
| Matched ratings | 25.000.095 |
| Unmatched ratings | 0, tương đương 0% |
| Duplicate movie key / rating pair groups sau dedup | 0 / 0 |
| Số phim trong movie_stats | 59.047 |
| Tổng rating_count | 25.000.095 |
| Phim có rating_count >= 50 | 13.176 |

Group keys: movieId, title, genres. Mỗi dòng movie_stats là một phim có ít nhất
một rating matched. Cột KPI: rating_count=count(*), avg_rating=avg(rating),
user_count=countDistinct(userId).

Đối soát: input = invalid + exact duplicates removed + clean;
joined_rows = clean ratings; sum(rating_count) = matched_rows.
Từ số phim input/output suy ra 3.376 phim không có rating; điều này khác với
unmatched ratings bằng 0.

Output root: output/checkpoint3/<snapshot-name>/.

| Thư mục Parquet | Nội dung |
| --- | --- |
| clean_ratings, clean_movies | Dữ liệu hợp lệ đã chuẩn hóa/dedup |
| ratings_enriched | Ratings kèm metadata và has_metadata |
| movie_stats | Thống kê theo phim |
| rejected_ratings, rejected_movies | Dòng không hợp lệ và lý do |
| unmatched_ratings | Ratings không khớp metadata |

Write mode overwrite theo snapshot, raw không bị sửa. Parquet có thể gồm nhiều
file part-*.parquet. Các preview top_rated_movies.csv và most_rated_movies.csv
được lưu trong evidence, tối đa 20 dòng mỗi file. Top rated áp dụng ngưỡng ít
nhất 50 ratings; ngưỡng này là quy tắc minh họa, chưa được tối ưu.

## 9. Baseline, execution plan và reproducibility

| Nội dung | Giá trị |
| --- | --- |
| Runtime lần đầu | 256.977 giây |
| Runtime rerun | 217.231 giây |
| Input size | 681.299.086 bytes |
| Input partitions | ratings 6; movies 1 |
| Python / Java / Spark | 3.11.17 / 17.0.18 / 3.5.7 |
| Master / timezone | local[2] / UTC |
| Shuffle partitions / AQE | 200 / true |
| Driver memory | 1 GB mặc định |
| Rerun | PASS; quality counts và bảng KPI giữ nguyên |

Runtime gồm Spark startup, kiểm tra hash, quality, processing, ghi/đọc lại output,
KPI validation, preview và digest; không gồm ingestion và spark.stop(). Chênh
lệch hai runtime chưa phải benchmark trước/sau tối ưu.

Plan được lưu bằng explain("formatted"):

- explain_join.txt thể hiện **BroadcastHashJoin LeftOuter BuildRight** và
  **BroadcastExchange** ở phía movies.
- explain_aggregation.txt có **HashAggregate** và **Exchange (8)**, cho thấy
  redistribution/shuffle trong aggregation.

Đây là plan DataFrame đã lưu; join plan ghi isFinalPlan=false, không phải toàn
bộ event log hay final AQE plan. Code không thêm broadcast hint, cache hoặc
repartition; Spark có thể tự chọn broadcast/AQE theo cấu hình mặc định.

Digest movie_stats của cả hai lần:

```text
15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb
```

Evidence snapshot được báo cáo:

- [Summary rerun](docs/evidence/checkpoint3/run_20261021T112109411641Z/summary.json).
- [Summary lần đầu](docs/evidence/checkpoint3/run_20261021T112109411641Z/summary_first_run.json).
- [Quality](docs/evidence/checkpoint3/run_20261021T112109411641Z/quality.json).
- [Schemas](docs/evidence/checkpoint3/run_20261021T112109411641Z/schemas.txt).
- [Top rated preview](docs/evidence/checkpoint3/run_20261021T112109411641Z/top_rated_movies.csv).
- [Most rated preview](docs/evidence/checkpoint3/run_20261021T112109411641Z/most_rated_movies.csv).
- [Báo cáo tổng hợp](reports/checkpoint3.md).

## 10. Quy ước raw, manifest và sample

Raw path: data/raw/movielens25m/ingest_date=YYYY-MM-DD/run_<UTC_TIMESTAMP>/.
Mỗi snapshot có manifest.json và thư mục ml-25m chứa ratings.csv, movies.csv,
README.txt. File paths trong manifest tương đối với thư mục snapshot.
Manifest lưu nguồn, run_id, thời gian UTC, kích thước và SHA-256.

ingest_date là ngày nạp, không phải ngày người dùng đánh giá phim. Mỗi lần
ingestion tạo snapshot mới; hiện chưa tự bỏ qua nguồn có cùng checksum.
Count và checksum không thay thế quality checks ngữ nghĩa trong processing.

Sample Checkpoint 2 lấy tối đa 100 record đầu của mỗi CSV, độc lập giữa hai file.
Đây là mẫu thử đọc, không đại diện thống kê hoặc dùng để huấn luyện. Không dùng
unmatched trên sample này để kết luận full dataset thiếu metadata.

## 11. Hạn chế và bước tiếp theo

- Mới kiểm chứng trên Spark local, chưa có replication/cluster nhiều máy.
- Nhiều raw snapshots giống nhau làm tăng dung lượng.
- Chưa tự động tải nguồn, bỏ qua snapshot trùng hoặc hoàn thiện recovery khi
  ingestion bị gián đoạn.
- Ngưỡng 50 ratings và baseline hiện tại chưa phải kết quả tối ưu.
- ALS, đánh giá mô hình, API và dashboard chưa triển khai.

Tiếp theo: hoàn thiện tài liệu/bản trình bày, chốt owner/deadline và commit;
Buổi 9–10 khảo sát shuffle/partition và benchmark trong điều kiện tương đương.

