# Checkpoint 5 — Nội dung 6 Slide Báo cáo & Kịch bản Pitch (6 phút)

> Bám sát 100% template **CHECKPOINT 5 / BÁO CÁO NHÓM (Buổi 12 · 6 slide)** và kịch bản workshop **3 phút kiến trúc/thiết kế · 2 phút demo & benchmark/quality · 1 phút phản biện**.
> File PowerPoint hoàn chỉnh (làm trực tiếp trên template mẫu `BigData_DoAn5_Checkpoint5_Report_Template.pptx`) tại: `reports/BigData_DoAn5_Checkpoint5_Report_Nhom5.pptx`.

---

## Slide 1 — Kiến trúc lưu trữ (≈ 1 phút)
**Header:** Nhóm: Lê Văn Đăng Khoa, Nguyễn Cửu Quốc Bảo, Nguyễn Đình Thi, Nguyễn Đình Hữu Phúc | Đề tài: Hệ thống gợi ý phim cá nhân hóa (MovieLens 25M) | Frozen CP4: `13ed66c`

### 01. Sơ đồ Bronze → Silver → Gold → Serving
- **BRONZE (Immutable Raw):** `ratings.csv` (646.84 MB, 25,000,095 rows) + `movies.csv` (2.90 MB, 62,423 rows) + `manifest.json` (SHA-256, không sửa đổi).
- **SILVER (Clean Parquet · Snappy):** `ratings_clean` & `ratings_enriched` (**partitionBy `rating_year`**, 25 files), `movies_clean` (1 file, unpartitioned), cách ly `rejected_*` & `unmatched_ratings`.
- **GOLD (Business KPI · Snappy):** `movie_kpi` (59,047 rows · 2.02 MB), `yearly_movie_kpi` (323,737 rows · 9.93 MB), `yearly_summary` (25 rows · 2.3 KB).
- **SERVING (Spark SQL CLI):** `src/serve_query.py` truy vấn trực tiếp Gold Parquet (0 shuffle, median 0.177s).

### 02. Lựa chọn công nghệ & lý do
- **Workload:** Batch analytics 25M ratings (lọc theo năm, tổng hợp KPI) + đầu vào sạch cho mô hình ALS. Không có OLTP.
- **Chọn Parquet Snappy + Data Lake 4 tầng:** Lưu theo cột, nhúng schema, hỗ trợ column pruning & partition pruning; giảm **82.99%** dung lượng so với CSV.
- **Phương án thay thế:** Không đưa cả 25M dòng vào SQL DB/MongoDB vì tốn index/RAM không cần thiết. Giai đoạn API Top-10 (B13–14) chỉ đồng bộ tầng **Gold nhỏ gọn** sang MongoDB/PostgreSQL với unique key + upsert.

---

## Slide 2 — Silver & Gold (≈ 1 phút)
**Header:** Snapshot: `run_20261021T112109411641Z` (681.30 MB) | Rules: explicit schema, `rating ∈ {0.5..5.0}`, `ID > 0`, `0 < ts ≤ ingest_utc`, exact dedup, unique key check.

### 01. Silver (Clean Structured Parquet)
- **`ratings_clean`:** 25,000,095 dòng · Grain: 1 rating (`userId, movieId` unique) · Partition `rating_year` (1995–2019) · **25 files (355.25 MB, TB 14.21 MB/file)**.
- **`movies_clean`:** 62,423 dòng · Grain: 1 phim (`movieId` unique) · **Không partition** (1 file · 1.55 MB — tránh small files).
- **`ratings_enriched`:** 25,000,095 dòng (left join many-to-one, `unmatched=0`) · Partition `rating_year` · **25 files (440.93 MB, TB 17.64 MB/file)**.
- **Kiểm soát small files:** `repartition(32, "rating_year")` giữ 1 file/năm; ghi nhận ngoại lệ biên `rating_year=1995` chỉ có 3 dòng (2.5 KB).

### 02. Gold (Business KPI Marts)
- **`movie_kpi` (2.02 MB, 1 file):** Grain = 1 phim (`movieId`, 59,047 dòng). KPI: `rating_count=COUNT(*)`, `rating_sum=SUM(rating)`, `avg_rating`, `user_count=COUNT(*)` (CP4 E01), `first/last_rating_year`.
- **`yearly_movie_kpi` (9.93 MB, 2 files):** Grain = 1 năm × 1 phim (`(rating_year, movieId)`, 323,737 dòng).
- **`yearly_summary` (2.3 KB, 1 file):** Grain = 1 năm (25 dòng, 1995–2019).
- **Sample `yearly_movie_kpi` (2019):** `(2019, 318, Shawshank Redemption, 3617 ratings, avg 4.3730)`.

---

## Slide 3 — Serving Query (≈ 1 phút · kèm Demo chạy thật)
**Header:** Người dùng: Biên tập nội dung & dịch vụ gợi ý cold-start | Câu hỏi: Top 10 phim điểm cao nhất năm 2019 (≥ 500 lượt đánh giá)

### 01. Query (Spark SQL trên `gold/yearly_movie_kpi`)
```sql
SELECT movieId, title, genres, rating_count,
       ROUND(avg_rating, 4) AS avg_rating, user_count
FROM yearly_movie_kpi
WHERE rating_year = 2019 AND rating_count >= 500
ORDER BY avg_rating DESC, rating_count DESC, movieId ASC
LIMIT 10;
```
- Lệnh demo trực tiếp (~5 giây): `python src/serve_query.py --year 2019 --min-year-ratings 500 --top-k 10`
- Đã kiểm chứng Q1, Q2 (Top 10 toàn hệ thống), Q3 (Xu hướng 1995–2019) đều `EXACT_MATCH` với Silver.

### 02. Output kiểm chứng (Snapshot `2026-10-21`, đơn vị: lượt / điểm thang 0.5–5.0)
| # | Phim (`movieId`) | Lượt (`rating_count`) | Điểm TB (`avg_rating`) |
| - | --- | ---: | ---: |
| 1 | Shawshank Redemption, The (1994) (`318`) | 3,617 | **4.3730** |
| 2 | 12 Angry Men (1957) (`1203`) | 805 | **4.3634** |
| 3 | Spirited Away (2001) (`5618`) | 1,934 | **4.3159** |
| 4 | Princess Mononoke (1997) (`3000`) | 758 | **4.3087** |
| 5 | Pulp Fiction (1994) (`296`) | 2,879 | **4.2886** |
*(Hiển thị Top 5 đại diện trên slide; đầy đủ Top 10 trong `serving_q1_top_movies_2019.json`)*

---

## Slide 4 — Benchmark (≈ 1 phút)
**Header:** Windows 11 · i5-13420H · 8 GB RAM · Spark 3.5.7 `local[2]` · 25,000,095 dòng Silver · 1 warm-up + 3 vòng luân phiên · `clearCache()` mỗi lượt

### 01. Số liệu thực tế (`reports/benchmark_storage.csv`)
| Phương án | Dung lượng (MB) | Files | Run 1 / 2 / 3 (s) | Median (s) | Tiết kiệm / Speedup |
| --- | ---: | ---: | --- | ---: | --- |
| **CSV (none)** | 2,592.92 MB | 8 | 44.87 / 37.34 / 34.49 | **37.344 s** | Baseline (1.00×) |
| **Parquet Flat (snappy)** | 581.17 MB | 8 | 7.46 / 4.83 / 7.03 | **7.030 s** | **−77.59% · 5.31×** |
| **Parquet Partitioned** | 440.93 MB | 25 | 2.82 / 2.97 / 2.99 | **2.974 s** | **−82.99% · 12.56×** |
| *Gold Serving (ref)* | *9.93 MB* | *2* | *0.25 / 0.12 / 0.18* | ***0.177 s*** | *(210.61× vs CSV)* |

### 02. Giải thích từ Execution Plan & Giới hạn
- **CSV:** `Batched: false`, quét & parse toàn bộ 2.59 GB text (25M dòng).
- **Parquet Flat:** `Batched: true`, column pruning `ReadSchema` (6/9 cột), `PushedFilters` → nhanh hơn **5.31×**.
- **Parquet Partitioned:** `PartitionFilters: (rating_year = 2019)` loại 24/25 năm, chỉ đọc 1 file **26.71 MB** (4.8% data) → nhanh hơn **12.56×** (2.36× vs Flat).
- **Gold Serving:** 0 `HashAggregate`, 0 `Exchange` → **0.177 s**.
- **Giới hạn:** Local mode (không đại diện cluster); không xóa OS page cache; CSV uncompressed vs Parquet Snappy kết hợp cả định dạng & codec.

---

## Slide 5 — Correctness & Rerun (≈ 1 phút)
**Header:** Bằng chứng: `quality.json`, `rerun_comparison.json`, `serving_verification.json`

### 01. Quality Gate (Không chỉ đếm dòng)
- **Bronze bất biến:** SHA-256 & bytes đối khớp `manifest.json` trước và sau chạy (`bronze_immutable=true`).
- **Input reconciliation:** Ratings `25,000,095 = 25,000,095 accepted + 0 rejected + 0 exact_dups`; Movies `62,423 = 62,423 + 0 + 0`.
- **Silver & Join:** 0 null bắt buộc, 0 trùng khóa `(userId, movieId)` và `movieId`, `unmatched = 0`.
- **Gold KPI & Anti-double-count:** Cả 3 bảng Gold có unique grain, `SUM(rating_count) = 25,000,095` và `SUM(rating_sum) = 88,346,697.0` khớp tuyệt đối Silver; roll-up `yearly_movie_kpi` khớp `movie_kpi` trên toàn bộ 59,047 phim.
- **Liên tục CP3→CP4→CP5:** `gold/movie_kpi` khớp nguyên mã SHA-256 CP3/CP4 (`15947f79...7af6bb2bb`).
- **Serving:** Q1, Q2, Q3 `EXACT_MATCH` khi chạy đối chiếu trực tiếp với Silver.

### 02. Rerun Idempotency (2 lần chạy độc lập, mode `overwrite`)
- **Run 1 (`328.394 s`) vs Run 2 (`324.215 s`)** trên cùng snapshot `run_20261021T112109411641Z`:
  - Số dòng 5 bảng Silver/Gold giữ nguyên 100% — **không nhân đôi**.
  - **7/7 mã băm SHA-256 logic** (sắp xếp theo khóa chính) khớp tuyệt đối → **`RERUN PASS`**.
  - *Phát hiện thực tế:* File bytes `ratings_enriched` chênh 0.04% (`462.16` vs `462.35 MB`) do thứ tự nén Parquet, khẳng định nguyên tắc **so sánh logic, không chỉ file bytes**.

---

## Slide 6 — Kết luận & Bước tiếp (≈ 1 phút)
**Header:** Repo: `https://github.com/khoela/movielens-bigdata` | README + Code + Evidence tái lập đầy đủ

### 01. Decision & Rủi ro còn tồn tại
- **Quyết định (KEEP):** Giữ kiến trúc Bronze (CSV bất biến) → Silver (Parquet Snappy, `partitionBy(rating_year)`, 1 file/năm) → Gold (3 bảng KPI không partition) → Serving (Spark SQL trên Gold).
- **Rủi ro & hướng xử lý:**
  1. `overwrite` cục bộ chưa có ACID → nâng cấp Delta Lake/Iceberg hoặc atomic swap ở production.
  2. Phân vùng biên `rating_year=1995` rất nhỏ (3 dòng / 2.5 KB) → theo dõi compaction nếu xuất hiện thêm phân vùng nhỏ.
  3. Spark `local[2]` 1 GB RAM còn disk spill khi `dropDuplicates` 25M dòng → tách cluster/tăng memory khi scale.

### 02. Next Action & Cầu nối Buổi 13–14
- **Buổi 13 (Streaming):** Giả lập luồng Kafka `user_rating_events` → Bronze append-only → Silver incremental dedup theo `(userId, movieId)` → cập nhật Gold KPI (latency mục tiêu 10–60s; giữ nguyên output contract).
- **Buổi 14–15 (Integration & ALS):** Huấn luyện ALS từ `silver/ratings_clean`, sinh Top-10 cá nhân hóa + fallback từ `gold/movie_kpi`, đồng bộ Gold/Top-10 sang MongoDB/API đạt P95 ≤ 2s.
- **Phân công:** Khoa (Storage/Streaming integration) · Bảo (ALS training & eval) · Thi (Serving API/MongoDB) · Phúc (Dashboard & test nghiệm thu).

---

## Phụ lục — Chuẩn bị trả lời 5 Câu hỏi phản biện (Slide 25 Buổi 12)

1. **Tại sao không lưu toàn bộ dữ liệu ở một database (SQL/MongoDB)?**
   - 25 triệu dòng ratings phục vụ batch analytics (quét cột, aggregate) và huấn luyện ALS; lưu dạng Parquet trên Data Lake tiết kiệm **83% dung lượng** và đọc theo cột nhanh mà không gánh chi phí B-Tree index/RAM của RDBMS hay document overhead của MongoDB. Khi cần phục vụ API độ trễ thấp (P95 ≤ 2s), chỉ đẩy **tầng Gold nhỏ gọn** (vài MB) vào database có unique index & upsert.
2. **Vì sao partition theo `rating_year`, không theo `userId` hay `movieId`?**
   - `rating_year` chỉ có **25 giá trị** (cardinality thấp), khớp trực tiếp truy vấn phân tích theo năm (`PartitionFilters` loại bỏ 24/25 phân vùng → đọc chỉ 4.8% dữ liệu) và chia tập temporal train/test cho ALS. Ngược lại `userId` (162,541 giá trị) hay `movieId` (59,047 giá trị) có cardinality quá cao, gây bùng nổ hàng chục/trăm nghìn file nhỏ (small-file problem).
3. **Nếu dữ liệu tăng 100 lần (2.5 tỷ ratings, ~44 GB Parquet) thì layout thay đổi thế nào?**
   - Mỗi năm sẽ tăng từ ~17 MB lên ~1.7 GB → cần chuyển sang **partition theo `(rating_year, rating_month)`** (300 phân vùng ~150 MB/phân vùng, đúng kích thước vàng 128–256 MB/file của Parquet/HDFS), chạy trên cluster phân tán (YARN/K8s + HDFS/S3), bỏ `repartition(32)` cố định mà tính động theo dung lượng để tránh 1 file quá lớn hoặc nhiều file nhỏ, và dùng định dạng bảng ACID (Delta Lake/Iceberg) cho incremental merge + Z-Ordering theo `movieId`/`userId`.
4. **Làm sao biết Gold không bị double count?**
   - Ba lớp bảo vệ đã kiểm chứng bằng code trong `storage_pipeline.py`:
     (1) Trước join đã kiểm tra `movies_clean` unique `movieId` (0 trùng) và `ratings_clean` unique `(userId, movieId)` (0 trùng); sau left join khẳng định `joined_rows == clean_rows == 25,000,095`.
     (2) Đối soát tổng KPI: `SUM(rating_count) == 25,000,095` và `SUM(rating_sum) == 88,346,697.0` trên cả 3 bảng Gold khớp tuyệt đối Silver.
     (3) Cross-Gold check: roll-up `yearly_movie_kpi` theo `movieId` và so sánh `exceptAll` với `movie_kpi` cho **0 dòng sai lệch** trên toàn bộ 59,047 phim.
5. **Chạy lại hai lần trên cùng snapshot có thay đổi kết quả không?**
   - **Không.** Pipeline dùng mode `overwrite` trên thư mục snapshot riêng (không append nên không nhân đôi), giữ Bronze bất biến. Hai lần chạy độc lập (`Run 1: 328.394s`, `Run 2: 324.215s`) cho số dòng và **7/7 mã SHA-256 logic khớp tuyệt đối** (`RERUN PASS` trong `rerun_comparison.json`). Chỉ file bytes Parquet vật lý có thể chênh ~0.04% do thứ tự nén giữa các task, nên luôn kiểm chứng bằng dữ liệu logic.

---

## Exit Ticket (Slide 30 Buổi 12)
1. **Lựa chọn lưu trữ quan trọng nhất hôm nay:** Tổ chức 4 tầng Medallion với **Parquet Snappy phân vùng `rating_year` (1 file/năm)** cho Silver, không partition cho các bảng nhỏ (`movies_clean`, Gold), và tách riêng Gold marts phục vụ Spark SQL Serving.
2. **Kết quả benchmark đáng tin nhất:** So sánh trên chính xác cùng 25,000,095 dòng `silver/ratings_enriched` (warm-up + 3 vòng luân phiên + kiểm tra kết quả khớp từng lượt): Parquet Partitioned giảm **82.99% dung lượng** (2,592.92 MB → 440.93 MB) và nhanh hơn **12.56×** so với CSV (37.344s → 2.974s), được lý giải trực tiếp bởi `Batched: true`, `ReadSchema` và `PartitionFilters` trong `explain("formatted")`.
3. **Rủi ro correctness/vận hành còn tồn tại:** Chế độ `overwrite` cục bộ chưa có ACID (rủi ro partial write nếu crash giữa chừng) và phân vùng biên `rating_year=1995` quá nhỏ (3 dòng / 2.5 KB).
4. **Bước tiếp theo & phụ trách:** Thiết kế luồng streaming Kafka → Bronze/Silver incremental (Buổi 13) và tích hợp ALS + MongoDB/API Serving (Buổi 14–15), giữ nguyên output contract đã chốt ở Checkpoint 5.
