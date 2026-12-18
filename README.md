﻿<!-- HANDOVER_CP6 -->
# Hệ thống gợi ý phim cá nhân hóa ở quy mô lớn — MovieLens 25M

**Nhóm 5:** Lê Văn Đăng Khoa · Nguyễn Cửu Quốc Bảo · Nguyễn Đình Thi · Nguyễn Đình Hữu Phúc
**Trạng thái:** Đã hoàn thành **6/7 checkpoint (CP1–CP6)** trên đầy đủ **25.000.095 ratings** và **62.423 movies** · **Readiness CP6:** **`CONDITIONAL`** (0 P0, 6/6 test T01–T06 PASS) · Cập nhật: **18/12/2026**.

---

## 1. Tiến độ dự án

| Checkpoint | Phạm vi & Kết quả đã kiểm chứng | Trạng thái |
| --- | --- | :---: |
| **CP1** | Xác định bài toán, tập dữ liệu MovieLens 25M và mục tiêu hệ thống gợi ý phim | Hoàn thành |
| **CP2** | Ingestion từ ZIP, raw snapshot bất biến, `manifest.json`, SHA-256, kiểm đếm và ingestion rerun | Hoàn thành |
| **CP3** | Explicit schema, quality checks, exact dedup, uniqueness, UTC, left join, Parquet, `movie_stats` và rerun PASS | Hoàn thành |
| **CP4** | Benchmark baseline/after (1 warm-up + 3 measured runs), tối ưu **E01** (`635.156s → 191.333s`, giảm `69.88%`, speedup `3.32×`), correctness PASS, **KEEP E01** | Hoàn thành (Frozen `13ed66c`) |
| **CP5** | Storage & Serving: Medallion 4 tầng (Bronze → Silver Parquet `partitionBy(rating_year)` → Gold 3 KPI marts → Spark SQL Serving); giảm **82.99%** đĩa, nhanh hơn **12.56×** trên Silver, Gold **0.177s**; RERUN PASS | Hoàn thành (`9086526`) |
| **CP6** | **Tích hợp E2E, Kiểm thử & Nghiệm thu thử:** 1 lệnh chạy trọn luồng (`src/run_e2e.py`) + config JSON + structured monitoring JSONL (`run_id=e2e_20261218T160343Z_da612c`, `377.031s`, `SUCCESS`); bộ test PySpark **T01–T06 đạt 6/6 PASS** trong sandbox (`src/run_tests_cp6.py`); `issue-log.md` (0 P0, 1 P1, 2 P2) | **Hoàn thành** |
| **CP7** | Hoàn thiện ALS + Top-10 cá nhân hóa (I01), staging atomic swap (I02), chạy chéo máy thứ 2 & bảo vệ cuối kỳ Buổi 15 | Kế tiếp |

---

## 2. Tích hợp End-to-End, Kiểm thử & Monitoring (Checkpoint 6)

### 2.1. Chạy thử ngay (Prerequisites, Setup, Run & Verify — đủ 5 mục bàn giao)
- **Prerequisites:** Windows 10/11 (PowerShell), Conda env `movielens` (Python `3.11.17`, OpenJDK `17.0.18`, PySpark `3.5.7` trong `requirements.txt`), Hadoop native binaries tại `C:\hadoop\bin\{winutils.exe, hadoop.dll}`. Xem biến mẫu tại [`.env.example`](.env.example) (không commit secret).
- **Data & Fixture:** Full dataset nguồn [GroupLens MovieLens 25M](https://grouplens.org/datasets/movielens/25m/) (giữ local, loại trừ khỏi Git). Để chạy kiểm thử ngay sau khi clone mà không cần tải 681 MB, repo đính kèm bộ fixture tổng hợp nhỏ tại [`data/fixtures/cp6_fixture/`](data/fixtures/cp6_fixture/README.md).
- **Lệnh chạy & xác minh (1 lệnh duy nhất):**

```powershell
cd "C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata"
conda activate movielens
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"

# A. Chạy trọn luồng 1 lệnh trên Fixture chuẩn (~15 giây, không cần dữ liệu 681 MB)
python src\run_e2e.py --config config\fixture_config.json

# B. Chạy tự động 6 bài test tích hợp PySpark T01–T06 trong sandbox (~60–90 giây -> 6/6 PASS)
python src\run_tests_cp6.py

# C. Chạy trọn luồng 1 lệnh trên FULL MovieLens 25M (~5–6 phút -> monitoring_log.jsonl)
python src\run_e2e.py --config config\pipeline_config.json

# D. Demo nhanh Serving Q1/Q2/Q3 trên Gold FULL 25M (~17 giây gồm khởi động Spark)
python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10
```

### 2.2. Kết quả chạy E2E & Kiểm thử T01–T06 đã kiểm chứng
- **FULL 25M E2E (`e2e_20261218T160343Z_da612c`):** `exit=0`, `377.031s` (`ingest_verify` 0.60s → `process_and_store` 372.04s → `serve` 4.36s, riêng SQL Q1 trên Gold `0.5136s`), đối khớp `25,000,095` ratings, `gold_rating_sum = 88,346,697.0`, SHA-256 CP3/CP4 `15947f79...bb2bb`, ghi sạch 1 bản ghi JSON không secret vào [`monitoring_log.jsonl`](docs/evidence/checkpoint6/monitoring_log.jsonl).
- **Test tích hợp T01–T06 ([`reports/test-results.csv`](reports/test-results.csv)):**
  - **T01 (Happy path):** PASS — Fixture 11r/5m → Silver `(7r, 4m)`, Gold 3 phim (`sum=26.0`), Q1 đúng `movieId=102 (count=3, avg=4.0)`.
  - **T02 (Quality):** PASS — Cách ly đúng `3` rating lỗi (`invalid_rating`, `invalid_userId`, `parse_error`), `1` duplicate, `1` movie lỗi, `1` unmatched.
  - **T03 (Reconciliation):** PASS — `raw = clean + rej + dup`, `sum(Silver) = sum(3 Gold) = 26.0`, cross-Gold 0 lệch, Serving `EXACT_MATCH`.
  - **T04 (Rerun):** PASS — Chạy lại khớp `6/6` SHA-256 logic, 0 nhân đôi (FULL 25M: `7/7` SHA-256 PASS).
  - **T05 (Fault safety):** PASS — Thiếu snapshot trong sandbox trả `exit=1`, log lỗi rõ ràng, **11/11 file Parquet cũ nguyên vẹn 100%**.
  - **T06 (Recovery):** PASS — Khôi phục input chuẩn & chạy lại trả `exit=0`, kết quả logic & Serving khớp 100% T01.
- **Sản phẩm Checkpoint 6:** [`src/run_e2e.py`](src/run_e2e.py), [`src/run_tests_cp6.py`](src/run_tests_cp6.py), [`config/pipeline_config.json`](config/pipeline_config.json), [`config/fixture_config.json`](config/fixture_config.json), [`reports/checkpoint6.md`](reports/checkpoint6.md), [`reports/test-results.csv`](reports/test-results.csv), [`reports/benchmark-cp6.csv`](reports/benchmark-cp6.csv), [`reports/issue-log.md`](reports/issue-log.md), [`reports/BigData_DoAn6_Checkpoint6_Report_Nhom5.pptx`](reports/BigData_DoAn6_Checkpoint6_Report_Nhom5.pptx), [`docs/huong_dan_checkpoint6.md`](docs/huong_dan_checkpoint6.md).
- **Giới hạn & Readiness (`CONDITIONAL`):** Chạy local `local[2]`, batch định kỳ (không streaming real-time); 0 lỗi P0, còn I01 (P1: tích hợp ALS + Top-10 cá nhân hóa), I02 (P2: staging atomic swap), I03 (P2: kiểm tra chéo máy thứ 2 + video dự phòng) được phân công rõ hạn `24/12/2026` trong [`reports/issue-log.md`](reports/issue-log.md).

---

<!-- HANDOVER_CP5 -->
## Chi tiết kiến trúc & benchmark từ Checkpoint 5 (Storage & Serving)

### 2.1. Sơ đồ 4 tầng Bronze → Silver → Gold → Serving

```mermaid
flowchart LR
    B["BRONZE (Raw bất biến)<br/>ratings.csv · 646.84 MB (25.00M)<br/>movies.csv · 2.90 MB (62.4K)<br/>manifest.json + SHA-256"]
    S["SILVER (Clean Parquet · Snappy)<br/>ratings_clean · 355.25 MB (25f, part. rating_year)<br/>movies_clean · 1.55 MB (1f, unpartitioned)<br/>ratings_enriched · 440.93 MB (25f, part. rating_year)<br/>rejected_* & unmatched_ratings"]
    G["GOLD (Business KPI · Snappy)<br/>movie_kpi · 2.02 MB (59,047 rows)<br/>yearly_movie_kpi · 9.93 MB (323,737 rows)<br/>yearly_summary · 2.3 KB (25 rows)"]
    V["SERVING (Spark SQL CLI)<br/>src/serve_query.py<br/>Q1 Top 10 năm 2019 (0.177s)<br/>Q2 Top 10 toàn cục · Q3 Xu hướng"]

    B -->|"Verify SHA-256<br/>Quality + Dedup + Unique Key"| S
    S -->|"Aggregate KPIs<br/>(CP4 E01 verified)"| G
    G -->|"Spark SQL<br/>0 Shuffle / 0 Exchange"| V
```

### 2.2. Storage Decision
- **Freeze Checkpoint 4:** Giữ nguyên `src/pipeline.py`, `src/benchmark_pipeline.py` và raw snapshot gốc từ commit `13ed66c`.
- **Workload:** Batch analytics 25M ratings (lọc theo thời gian, tổng hợp KPI) và dữ liệu sạch đầu vào cho ALS; không có giao dịch OLTP dòng đơn ở mốc này.
- **Công nghệ lưu trữ:** Chọn **Data Lake Parquet nén Snappy** cho Silver & Gold và **Spark SQL** cho Serving thay vì đưa toàn bộ 25M dòng vào SQL DB/MongoDB (tránh tốn RAM/index). Ở giai đoạn API Top-10 (Buổi 13–14), chỉ đồng bộ **tầng Gold nhỏ gọn** (<10 MB) sang MongoDB/PostgreSQL với unique key + upsert.
- **Partition key & kiểm soát small files:**
  - `silver/ratings_clean` & `silver/ratings_enriched`: `partitionBy("rating_year")` (25 giá trị: 1995–2019), dùng `repartition(32, "rating_year")` trước khi ghi để mỗi năm tạo **đúng 1 file Parquet** (trung bình `14.21–17.64 MB/file`). Tránh `userId` (162,541 giá trị) và `movieId` (59,047 giá trị) vì cardinality quá cao gây bùng nổ file nhỏ. Ghi nhận trung thực ngoại lệ biên `rating_year=1995` chỉ có 3 dòng (`2.5 KB`).
  - `silver/movies_clean` (`1.55 MB`) và 3 bảng **Gold** (`≤ 9.93 MB`): **không partition** để tránh overhead metadata/small files.

---

## 3. Chi tiết các tầng dữ liệu (FULL MovieLens 25M)

- **Input snapshot (Bronze bất biến):** `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z` (`681,299,086 bytes`).
- **Output root (local, không commit Git):** `output/checkpoint5/run_20261021T112109411641Z/`.

| Tầng / Bảng | Định dạng & Partition | Grain (Khóa duy nhất) | Số dòng | Files | Dung lượng |
| --- | --- | --- | ---: | ---: | ---: |
| **Bronze** `ratings.csv` / `movies.csv` | Raw CSV (bất biến) | Raw snapshot + manifest | 25,000,095 / 62,423 | 2 | 649.74 MB |
| **Silver** `silver/ratings_clean` | Parquet Snappy · `rating_year` | 1 rating · `(userId, movieId)` | 25,000,095 | 25 | 355.25 MB |
| **Silver** `silver/movies_clean` | Parquet Snappy · Unpartitioned | 1 phim · `movieId` | 62,423 | 1 | 1.55 MB |
| **Silver** `silver/ratings_enriched` | Parquet Snappy · `rating_year` | 1 rating kèm metadata | 25,000,095 | 25 | 440.93 MB |
| **Silver** `rejected_*` / `unmatched_ratings` | Parquet Snappy · Quarantine | Bản ghi lỗi / không khớp | 0 / 0 / 0 | 3 | < 3 KB |
| **Gold** `gold/movie_kpi` | Parquet Snappy · Unpartitioned | 1 phim có rating · `movieId` | 59,047 | 1 | 2.02 MB |
| **Gold** `gold/yearly_movie_kpi` | Parquet Snappy · Unpartitioned | 1 năm × 1 phim · `(rating_year, movieId)` | 323,737 | 2 | 9.93 MB |
| **Gold** `gold/yearly_summary` | Parquet Snappy · Unpartitioned | 1 năm · `rating_year` | 25 | 1 | 2.3 KB |

---

## 4. Serving Layer — Truy vấn nghiệp vụ chạy thật

Script CLI độc lập: [`src/serve_query.py`](src/serve_query.py) phục vụ 3 truy vấn Spark SQL đọc trực tiếp từ tầng Gold:
- **Q1 (Chính — Biên tập nội dung & cold-start theo năm):** Top 10 phim điểm trung bình cao nhất năm 2019 (`rating_count >= 500`) từ `gold/yearly_movie_kpi`:
  ```sql
  SELECT movieId, title, genres, rating_count, ROUND(avg_rating, 4) AS avg_rating, user_count
  FROM yearly_movie_kpi
  WHERE rating_year = 2019 AND rating_count >= 500
  ORDER BY avg_rating DESC, rating_count DESC, movieId ASC
  LIMIT 10;
  ```
  *Top 3 kết quả kiểm chứng (`EXACT_MATCH` với Silver):* `#1` *Shawshank Redemption, The (1994)* (`3,617` lượt, `4.3730`), `#2` *12 Angry Men (1957)* (`805` lượt, `4.3634`), `#3` *Spirited Away* (`1,934` lượt, `4.3159`). Đầy đủ Top 10 tại [`serving_q1_top_movies_2019.json`](docs/evidence/checkpoint5/run_20261021T112109411641Z/serving_q1_top_movies_2019.json).
- **Q2 (Global popularity fallback):** Top 10 phim toàn hệ thống (`rating_count >= 50`) từ `gold/movie_kpi` — `#1` *Planet Earth II (2016)* (`1,124` lượt, `4.4831`), khớp CP3/CP4.
- **Q3 (Xu hướng theo năm):** Tổng lượt đánh giá, số phim hoạt động và điểm trung bình 1995–2019 từ `gold/yearly_summary`.

---

## 5. Benchmark lưu trữ & Execution Plan (FULL 25M)

**Protocol:** Cùng **25.000.095 dòng** logic `silver/ratings_enriched`, cùng truy vấn nghiệp vụ Q1 (action `.collect()`), cùng môi trường (`Windows 11`, Intel Core i5-13420H, 8 GB RAM, Python `3.11.17`, OpenJDK `17.0.18`, PySpark `3.5.7`, `local[2]`, UTC, `shuffle_partitions=200`, `AQE=true`), 1 warm-up loại khỏi thống kê, 3 vòng đo luân phiên thứ tự, `spark.catalog.clearCache()` trước mỗi lượt, kiểm tra kết quả khớp Gold ở mọi lượt.

| Phương án | Scope | Dung lượng (MB) | Files | Run 1 / 2 / 3 (s) | Median (s) | Tiết kiệm vs CSV | Speedup vs CSV |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |
| **CSV (flat, `none`)** | Silver (25.00M) | 2,592.92 MB | 8 | 44.87 / 37.34 / 34.49 | **37.344 s** | 0.00% | 1.00× |
| **Parquet (flat, `snappy`)** | Silver (25.00M) | 581.17 MB | 8 | 7.46 / 4.83 / 7.03 | **7.030 s** | **−77.59%** | **5.31×** |
| **Parquet (partitioned `rating_year`, `snappy`)** | Silver (25.00M) | 440.93 MB | 25 | 2.82 / 2.97 / 2.99 | **2.974 s** | **−82.99%** | **12.56×** *(2.36× vs Flat)* |
| *Gold Serving (`yearly_movie_kpi`, `snappy`)* | *Gold (323.7K)* | *9.93 MB* | *2* | *0.25 / 0.12 / 0.18* | ***0.177 s*** | *(−99.62%)* | *(210.61× vs CSV)* |

- **Giải thích từ `explain("formatted")`:** CSV dùng `Batched: false` (đọc & parse tuần tự toàn bộ `2.59 GB`); Parquet phẳng dùng `Batched: true` + column pruning `ReadSchema` (6/9 cột) + `PushedFilters`; Parquet phân vùng kích hoạt `PartitionFilters: (rating_year = 2019)` loại 24/25 phân vùng (chỉ đọc 1 file `26.71 MB` = `4.8%` dữ liệu); Gold Serving có **0 `HashAggregate` / 0 `Exchange`**.
- **Giới hạn phép đo:** Chạy trên Spark `local[2]` (không đại diện cluster phân tán); không xóa OS page cache giữa các vòng (đã xoay vòng thứ tự đo); CSV không nén vs Parquet Snappy phản ánh cấu hình thực tế, không tách riêng ảnh hưởng định dạng và nén.

---

## 6. Quality Gate & Rerun Verification

- **Bronze immutability:** SHA-256 & byte size khớp `manifest.json` trước và sau khi chạy (`bronze_immutable = true`).
- **Input reconciliation:** Ratings `25,000,095 = 25,000,095 accepted + 0 rejected + 0 exact_dups`; Movies `62,423 = 62,423 + 0 + 0`.
- **Silver & Join:** `0` null bắt buộc, `0` trùng khóa `(userId, movieId)` và `movieId`, `joined_rows = 25,000,095`, `unmatched = 0`.
- **Gold KPI & Anti-double-count:** Cả 3 bảng Gold có unique grain, khớp tuyệt đối `SUM(rating_count) = 25,000,095` và `SUM(rating_sum) = 88,346,697.0` với Silver; roll-up `yearly_movie_kpi` khớp `movie_kpi` **0 dòng lệch** trên toàn bộ `59,047` phim.
- **Liên tục CP3 → CP4 → CP5:** `gold/movie_kpi` tái tạo đúng mã SHA-256 của CP3/CP4 (`15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb`).
- **Serving vs Silver:** Cả Q1, Q2, Q3 đạt `EXACT_MATCH` ([`serving_verification.json`](docs/evidence/checkpoint5/run_20261021T112109411641Z/serving_verification.json)).
- **Rerun Idempotency (`RERUN PASS`):** 2 lần chạy độc lập (`Run 1: 328.394s`, `Run 2: 324.215s`, mode `overwrite`) cho số dòng và **7/7 SHA-256 logic khớp 100%**, không nhân đôi dữ liệu ([`rerun_comparison.json`](docs/evidence/checkpoint5/run_20261021T112109411641Z/rerun_comparison.json)).

---

## 7. Hướng dẫn cài đặt, tái lập & Demo Checkpoint 5

Yêu cầu môi trường: Conda `movielens` (Python 3.11.17, OpenJDK 17.0.18, PySpark 3.5.7), `C:\hadoop\bin\{winutils.exe, hadoop.dll}`, và raw snapshot đã ingest từ `incoming/ml-25m.zip`. Xem chi tiết tại [docs/huong_dan_checkpoint5.md](docs/huong_dan_checkpoint5.md).

```powershell
# Mở PowerShell tại thư mục gốc repo
cd "C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata"
conda activate movielens
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
$snapshot = "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z"

# 1. Build Silver & Gold từ Bronze (chạy 2 lần cùng snapshot để kiểm chứng RERUN PASS)
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50

# 2a. Demo nhanh Serving trên lớp (~17 giây gồm khởi động Spark, chỉ đọc Gold)
python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10

# 2b. Chạy Serving kèm đối chiếu trực tiếp với Silver & xuất toàn bộ evidence
python src\serve_query.py --year 2019 --min-year-ratings 500 --min-overall-ratings 50 --top-k 10 --verify-against-silver --save-evidence

# 3. Chạy benchmark công bằng CSV vs Parquet Flat vs Parquet Partitioned (+ Gold Serving)
python src\benchmark_storage.py --year 2019 --min-year-ratings 500 --top-k 10 --rounds 3 --flat-partitions 8
```

---

## 8. Danh mục mã nguồn, báo cáo & bằng chứng

| Thành phần | Đường dẫn |
| --- | --- |
| Storage pipeline CP5 (Bronze → Silver → Gold + Quality/Rerun) | [`src/storage_pipeline.py`](src/storage_pipeline.py) |
| Serving CLI CP5 (Spark SQL trên Gold + verify vs Silver) | [`src/serve_query.py`](src/serve_query.py) |
| Storage benchmark runner CP5 (CSV vs Parquet) | [`src/benchmark_storage.py`](src/benchmark_storage.py) |
| Pipeline CP3/CP4 (frozen E01) & benchmark runner CP4 | [`src/pipeline.py`](src/pipeline.py), [`src/benchmark_pipeline.py`](src/benchmark_pipeline.py), [`src/quality_report.py`](src/quality_report.py) |
| Báo cáo đầy đủ Checkpoint 5 | [`reports/checkpoint5.md`](reports/checkpoint5.md) |
| Slide báo cáo 6 trang (theo template mẫu — Nhóm 5) | [`reports/BigData_DoAn5_Checkpoint5_Report_Nhom5.pptx`](reports/BigData_DoAn5_Checkpoint5_Report_Nhom5.pptx) |
| Nội dung 6 slide, kịch bản pitch & trả lời 5 câu phản biện | [`reports/slides_checkpoint5.md`](reports/slides_checkpoint5.md) |
| Log benchmark lưu trữ CP5 | [`reports/benchmark_storage.csv`](reports/benchmark_storage.csv) |
| Hướng dẫn tái lập & demo 2 phút CP5 | [`docs/huong_dan_checkpoint5.md`](docs/huong_dan_checkpoint5.md) |
| Thư mục Evidence FULL CP5 (JSON, CSV, schemas, layout, plans) | [`docs/evidence/checkpoint5/run_20261021T112109411641Z/`](docs/evidence/checkpoint5/run_20261021T112109411641Z/) |

*Lưu ý Git:* Raw CSV, file ZIP, thư mục Parquet output (`output/`) và event logs lớn (`logs/`) được loại trừ trong `.gitignore` và chỉ lưu local.

---

## 9. Lộ trình tiếp theo (Buổi 13–15)

- **Buổi 13 — Streaming (Kafka):** Giả lập luồng sự kiện `user_rating_events` (JSON: `userId, movieId, rating, event_ts_utc`), latency mục tiêu 10–60s; ghi **Bronze append-only** → **Silver incremental dedup theo `(userId, movieId)`** → cập nhật **Gold** (giữ nguyên output contract đã chốt ở CP5).
- **Buổi 14 — Mô hình ALS & Tích hợp hệ thống:** Chia train/validation/test theo thời gian từ `silver/ratings_clean`, huấn luyện ALS, đánh giá RMSE / Recall@10 / coverage, sinh Top-10 cá nhân hóa + fallback từ `gold/movie_kpi`.
- **Buổi 14–15 — Serving API, Dashboard & Nghiệm thu:** Đồng bộ tầng Gold & bảng Top-10 vào MongoDB/API với unique key + upsert, đo mục tiêu **P95 ≤ 2 giây trên 100 request**, hoàn thiện dashboard và demo bảo vệ.
- **Phân công Nhóm 5:** Khoa (Storage & Streaming pipeline) · Bảo (ALS training & evaluation) · Thi (MongoDB & Serving API) · Phúc (Dashboard & kiểm thử toàn luồng).

---

<!-- HANDOVER_CP4 -->
## Lịch sử đối chiếu: Bàn giao Checkpoint 4 (E01 — Frozen `13ed66c`)

Môi trường đã dùng cho FULL benchmark CP4: Python 3.11.17, Java 17.0.18,
PySpark 3.5.7, Windows, Spark local[2], UTC.

| CP4 | Baseline (`baseline_20261119T034316325631Z`) | After E01 (`after_20261120T092850503930Z`) |
| --- | ---: | ---: |
| Measured runs (+ 1 warm-up loại khỏi median) | 3 | 3 |
| Median runtime | 635.156 giây | 191.333 giây |

- **Tối ưu E01:** Thay `countDistinct(userId)` bằng `count(*)` sau khi đã xác thực `userId` non-null, unique `(userId, movieId)` và join không nhân dòng. Aggregation giảm từ 2 xuống 1 Exchange, shuffle write giảm ~98.22%, disk spill tại aggregation về 0; median giảm **69.88%** (speedup quan sát **3.32×**), correctness PASS (**KEEP E01**).
- Bằng chứng CP4: [`reports/benchmark.csv`](reports/benchmark.csv), [`reports/experiment-E01.md`](reports/experiment-E01.md), [`reports/explain-before.txt`](reports/explain-before.txt), [`reports/explain-after.txt`](reports/explain-after.txt), [`docs/evidence/checkpoint4/`](docs/evidence/checkpoint4/).

---

Phần bên dưới giữ tài liệu chi tiết tại mốc CP3 để tham khảo hướng dẫn cài đặt môi trường Conda/Java/Hadoop và chuẩn bị raw snapshot từ đầu.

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

