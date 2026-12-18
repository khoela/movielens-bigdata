# Checkpoint 5 — Storage & Serving (MovieLens 25M)

**Trạng thái:** **PASS (FULL MovieLens 25M)** · **Ngày đo & tổng hợp:** 18/12/2026 (UTC `2026-12-18`).

---

## 1. Thông tin nhóm & bàn giao (Mẫu nộp Checkpoint 5)

| Thông tin | Kết quả |
| --- | --- |
| Nhóm / thành viên | Nhóm 5 — Lê Văn Đăng Khoa, Nguyễn Cửu Quốc Bảo, Nguyễn Đình Thi, Nguyễn Đình Hữu Phúc |
| Đề tài | Hệ thống gợi ý phim cá nhân hóa ở quy mô lớn (MovieLens 25M) |
| Repo GitHub | https://github.com/khoela/movielens-bigdata |
| Commit CP4 (frozen baseline) | `13ed66c` (giữ nguyên `src/pipeline.py` đã áp dụng E01 và toàn bộ raw snapshot) |
| Input snapshot (Bronze) | `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z` (681,299,086 bytes; SHA-256 đối khớp `manifest.json`) |
| Kiến trúc & lựa chọn | 4 tầng **Bronze (Raw CSV bất biến) → Silver (Parquet Snappy, phân vùng `rating_year`) → Gold (Parquet Snappy KPI marts) → Serving (Spark SQL trên Gold)** |
| Bronze / Silver / Gold | Xem Mục 3 (paths, schema, grain, rows, files, bytes, partition breakdown) |
| Serving query | 3 truy vấn nghiệp vụ Spark SQL (Q1 Top 10 phim năm 2019, Q2 Top 10 toàn hệ thống, Q3 Xu hướng theo năm) — `EXACT_MATCH` 100% với Silver |
| Benchmark | `reports/benchmark_storage.csv` & `docs/evidence/checkpoint5/run_20261021T112109411641Z/benchmark_summary.json` (CSV 2,592.92 MB / 37.344s vs Parquet Flat 581.17 MB / 7.030s vs Parquet Partitioned 440.93 MB / 2.974s; Gold Serving 9.93 MB / 0.177s) |
| Correctness / rerun | `quality.json`, `rerun_comparison.json`, `serving_verification.json` — **RERUN PASS** (7/7 SHA-256 logic khớp tuyệt đối, 0 nhân đôi) |
| Blocker / next action | Không có blocker chặn CP5. Bước tiếp: Buổi 13–14 thiết kế luồng streaming sự kiện rating mới (Kafka → Silver incremental / dedup), ALS + API phục vụ Top-10 cá nhân hóa |

---

## 2. Kiến trúc lưu trữ & Storage Decision

### 2.1. Sơ đồ kiến trúc 4 tầng

```mermaid
flowchart LR
    B["BRONZE (Immutable Raw)<br/>ratings.csv (646.8 MB, 25.00M rows)<br/>movies.csv (2.9 MB, 62.4K rows)<br/>manifest.json + SHA-256"]
    S["SILVER (Clean Parquet · Snappy)<br/>ratings_clean (25 files, partition rating_year)<br/>movies_clean (1 file, unpartitioned)<br/>ratings_enriched (25 files, partition rating_year)<br/>rejected_* & unmatched_ratings"]
    G["GOLD (Business KPI Marts · Snappy)<br/>movie_kpi (59,047 rows, 2.02 MB)<br/>yearly_movie_kpi (323,737 rows, 9.93 MB)<br/>yearly_summary (25 rows, 2.3 KB)"]
    V["SERVING (Spark SQL CLI)<br/>src/serve_query.py<br/>Q1: Top 10 năm 2019 (0.177s)<br/>Q2: Top 10 toàn cục (0.381s)<br/>Q3: Xu hướng 1995–2019"]
    N["Giai đoạn tiếp (B13–14)<br/>ALS Training từ Silver<br/>MongoDB/API phục vụ Top-10 từ Gold"]

    B -->|"Verify SHA-256<br/>Schema + Quality + Dedup"| S
    S -->|"Verified Unique Keys<br/>Aggregate KPIs"| G
    G -->|"Spark SQL<br/>0 Shuffle / 0 Exchange"| V
    S -.->|"Clean training input"| N
    G -.->|"Precomputed marts"| N
```

### 2.2. Storage Decision (Brief Mục 6)

- **Workload:** Batch analytics quy mô 25.000.095 lượt đánh giá (1995–2019), lọc theo thời gian (`rating_year`) & ngưỡng lượt đánh giá, tổng hợp KPI theo phim và theo năm, đồng thời cung cấp dữ liệu sạch đầu vào cho mô hình ALS ở các checkpoint tiếp theo. Không có giao dịch OLTP ở mốc này.
- **Lựa chọn công nghệ:** **Data Lake phân tầng trên local filesystem sử dụng Apache Parquet (nén Snappy) cho Silver & Gold**, giữ **Bronze ở dạng Raw CSV bất biến kèm `manifest.json`**, và **Serving bằng Spark SQL đọc trực tiếp bảng Gold materialized**.
- **Lý do lựa chọn & phương án thay thế đã cân nhắc:**
  - *Tại sao không dùng 1 database duy nhất (RDBMS/MongoDB) cho toàn bộ 25M dòng?* Dữ liệu gốc 25M dòng chủ yếu đọc quét cột cho analytics và huấn luyện ALS; đưa toàn bộ vào SQL DB/MongoDB làm tăng mạnh dung lượng index/RAM và chi phí ghi nạp mà không có nhu cầu giao dịch ACID dòng đơn. Khi sang giai đoạn API phục vụ Top-10 cá nhân hóa, chỉ cần đẩy **tầng Gold nhỏ gọn** (ví dụ `movie_kpi` 59K dòng ~2 MB hoặc Top-10 precomputed cho 162K user) vào MongoDB/PostgreSQL với unique index và upsert.
  - *Tại sao chọn Parquet Snappy thay vì CSV/JSON?* Parquet lưu theo cột (columnar), nhúng sẵn schema tường minh, hỗ trợ **column pruning (`ReadSchema`)**, **predicate pushdown (`PushedFilters`)** và **vectorized batched scan (`Batched: true`)**, đồng thời nén Snappy giảm **77.59%–82.99%** dung lượng đĩa so với CSV không nén.
- **Quyết định Partition Key:**
  - `silver/ratings_clean` và `silver/ratings_enriched`: **partition vật lý theo `rating_year`** (25 giá trị: 1995–2019). Cardinality thấp, khớp trực tiếp truy vấn lọc theo năm (`PartitionFilters` cắt 24/25 phân vùng) và thuận tiện chia tập train/val/test theo thời gian cho ALS.
  - *Không chọn `userId` (162,541 giá trị) hay `movieId` (59,047 giá trị)* làm partition key vì cardinality quá cao sẽ tạo hàng chục/trăm nghìn thư mục và file siêu nhỏ (small-file explosion).
  - `silver/movies_clean` (1.55 MB), `gold/movie_kpi` (2.02 MB), `gold/yearly_movie_kpi` (9.93 MB), `gold/yearly_summary` (2.3 KB): **không partition** vì dung lượng nhỏ; ép partition sẽ làm tăng chi phí metadata và mở file mà không mang lại lợi ích pruning đáng kể.
- **Rủi ro small files / cập nhật / consistency & giải pháp:**
  - *Small-file risk khi partition theo năm:* Nếu ghi thẳng từ nhiều Spark partitions, mỗi năm sẽ sinh nhiều file nhỏ. **Giải pháp đã áp dụng:** `repartition(32, "rating_year")` trước `partitionBy("rating_year")` để mỗi năm sinh **đúng 1 file Parquet** (25 file, trung bình **14.21 MB/file** ở `ratings_clean` và **17.64 MB/file** ở `ratings_enriched`). Ghi nhận trung thực ngoại lệ skew tự nhiên: `rating_year=1995` chỉ có 3 dòng (file `2,568 B`), chấp nhận được vì chỉ có 1 năm biên lịch sử (nếu dữ liệu thực tế có nhiều phân vùng siêu nhỏ sẽ gom nhóm `<=1996` hoặc compaction định kỳ).
  - *Rủi ro cập nhật & consistency:* Ghi đè (`mode("overwrite")`) trên thư mục cục bộ không phải giao dịch nguyên tử (ACID) như Delta Lake / Iceberg. **Giải pháp:** Bronze bất biến hoàn toàn; mọi output ghi vào thư mục riêng gắn `snapshot_name` (`output/checkpoint5/<snapshot_name>/`); kiểm tra quality gate sau khi đọc lại từ đĩa; ở production sẽ nâng cấp lên Delta Lake/Iceberg hoặc atomic directory swap.

---

## 3. Chi tiết các tầng Bronze / Silver / Gold

Snapshot cố định: `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z`.
Output root (local, không commit Git): `output/checkpoint5/run_20261021T112109411641Z/`.

### 3.1. Bảng tổng hợp tầng dữ liệu (số liệu thực tế Run 2)

| Tầng / Bảng | Định dạng & Partition | Grain & Khóa duy nhất | Số dòng | Số file (`part-*`) | Tổng dung lượng | TB / file |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| **Bronze** `ml-25m/ratings.csv` | Raw CSV (bất biến) | Raw event | 25,000,095 | 1 | 678,260,987 B (646.84 MB) | 646.84 MB |
| **Bronze** `ml-25m/movies.csv` | Raw CSV (bất biến) | Raw catalog | 62,423 | 1 | 3,038,099 B (2.90 MB) | 2.90 MB |
| **Silver** `silver/ratings_clean` | Parquet Snappy · `partitionBy(rating_year)` | 1 dòng = 1 rating hợp lệ · `(userId, movieId)` | 25,000,095 | 25 | 372,508,354 B (355.25 MB) | 14.21 MB |
| **Silver** `silver/movies_clean` | Parquet Snappy · Unpartitioned | 1 dòng = 1 phim · `movieId` | 62,423 | 1 | 1,629,975 B (1.55 MB) | 1.55 MB |
| **Silver** `silver/ratings_enriched` | Parquet Snappy · `partitionBy(rating_year)` | 1 dòng = 1 rating kèm metadata · `(userId, movieId)` | 25,000,095 | 25 | 462,345,457 B (440.93 MB) | 17.64 MB |
| **Silver** `silver/rejected_ratings` | Parquet Snappy · Quarantine | Bản ghi rating lỗi + `rejection_reason` | 0 | 1 | 766 B | 766 B |
| **Silver** `silver/rejected_movies` | Parquet Snappy · Quarantine | Bản ghi movie lỗi + `rejection_reason` | 0 | 1 | 691 B | 691 B |
| **Silver** `silver/unmatched_ratings` | Parquet Snappy · Quarantine | Rating không khớp `movies_clean` | 0 | 1 | 1,006 B | 1,006 B |
| **Gold** `gold/movie_kpi` | Parquet Snappy · Unpartitioned | 1 dòng = 1 phim có rating matched · `movieId` | 59,047 | 1 | 2,118,327 B (2.02 MB) | 2.02 MB |
| **Gold** `gold/yearly_movie_kpi` | Parquet Snappy · Unpartitioned | 1 dòng = 1 năm × 1 phim · `(rating_year, movieId)` | 323,737 | 2 | 10,416,755 B (9.93 MB) | 4.97 MB |
| **Gold** `gold/yearly_summary` | Parquet Snappy · Unpartitioned | 1 dòng = 1 năm đánh giá · `rating_year` | 25 | 1 | 2,309 B (0.002 MB) | 2.3 KB |

### 3.2. Data Contracts & KPI Formulas (Gold Layer)

1. **`gold/movie_kpi`** (Freshness: batch snapshot `2026-10-21T11:21:09Z`, overwrite theo snapshot):
   - Grain: 1 dòng = 1 phim có ≥ 1 rating khớp metadata (`movieId` unique; 59,047 phim; 3,376 phim trong catalog chưa có rating).
   - Cột & công thức:
     - `rating_count = COUNT(*)` (đơn vị: lượt đánh giá)
     - `rating_sum = SUM(rating)` (đơn vị: tổng điểm; chính xác nhị phân vì mọi rating là bội số `0.5`)
     - `avg_rating = AVG(rating) = rating_sum / rating_count` (thang `0.5–5.0`)
     - `user_count = COUNT(*)` (người dùng duy nhất; tương đương `COUNT(DISTINCT userId)` đã chứng minh ở CP4 E01 nhờ invariant unique `(userId, movieId)`, non-null `userId`, left join không nhân dòng)
     - `first_rating_year = MIN(rating_year)`, `last_rating_year = MAX(rating_year)` (năm UTC).
2. **`gold/yearly_movie_kpi`**:
   - Grain: 1 dòng = 1 năm đánh giá (`rating_year`) × 1 phim (`movieId`), 323,737 dòng.
   - Cột: `rating_year, movieId, title, genres, rating_count, rating_sum, avg_rating, user_count`.
3. **`gold/yearly_summary`**:
   - Grain: 1 dòng = 1 năm đánh giá (`rating_year`, 25 năm từ 1995 đến 2019).
   - Cột: `rating_year, total_ratings, distinct_movies, rating_sum, avg_rating`.

Schema chi tiết và cây phân vùng theo từng năm nằm tại:
- `docs/evidence/checkpoint5/run_20261021T112109411641Z/schemas.txt`
- `docs/evidence/checkpoint5/run_20261021T112109411641Z/tree_layout.txt`
- Mẫu dữ liệu (sample rows): `docs/evidence/checkpoint5/run_20261021T112109411641Z/samples/`

---

## 4. Serving Layer — Truy vấn nghiệp vụ thật

Script thực thi độc lập: `python src/serve_query.py --verify-against-silver --save-evidence`.

### 4.1. Truy vấn chính (Q1): Top 10 phim xuất sắc năm 2019 (≥ 500 lượt đánh giá)
- **Người dùng nghiệp vụ:** Đội biên tập nội dung & Dịch vụ gợi ý cold-start theo năm gần nhất.
- **Nguồn:** `gold/yearly_movie_kpi` (Spark SQL temp view `yearly_movie_kpi`).
- **Snapshot:** `run_20261021T112109411641Z` · **Filter:** `rating_year = 2019`, `rating_count >= 500`, `LIMIT 10`.
- **SQL:**
```sql
SELECT movieId, title, genres, rating_count, rating_sum,
       ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating, user_count
FROM yearly_movie_kpi
WHERE rating_year = 2019 AND rating_count >= 500
ORDER BY avg_rating DESC, rating_count DESC, movieId ASC
LIMIT 10
```
- **Kết quả kiểm chứng (`EXACT_MATCH` với Silver):**

| Hạng | `movieId` | Tên phim (`title`) | Thể loại (`genres`) | `rating_count` (lượt) | `avg_rating` (điểm 0.5–5.0) | `user_count` (user) |
| ---: | ---: | --- | --- | ---: | ---: | ---: |
| 1 | 318 | Shawshank Redemption, The (1994) | Crime\|Drama | 3,617 | 4.3730 | 3,617 |
| 2 | 1203 | 12 Angry Men (1957) | Drama | 805 | 4.3634 | 805 |
| 3 | 5618 | Spirited Away (Sen to Chihiro no kamikakushi) (2001) | Adventure\|Animation\|Fantasy | 1,934 | 4.3159 | 1,934 |
| 4 | 3000 | Princess Mononoke (Mononoke-hime) (1997) | Action\|Adventure\|Animation\|Drama\|Fantasy | 758 | 4.3087 | 758 |
| 5 | 296 | Pulp Fiction (1994) | Comedy\|Crime\|Drama\|Thriller | 2,879 | 4.2886 | 2,879 |
| 6 | 1221 | Godfather: Part II, The (1974) | Crime\|Drama | 1,527 | 4.2737 | 1,527 |
| 7 | 858 | Godfather, The (1972) | Crime\|Drama | 2,429 | 4.2641 | 2,429 |
| 8 | 2959 | Fight Club (1999) | Action\|Crime\|Drama\|Thriller | 3,444 | 4.2384 | 3,444 |
| 9 | 1201 | Good, the Bad and the Ugly, The (1966) | Action\|Adventure\|Western | 817 | 4.2203 | 817 |
| 10 | 44555 | Lives of Others, The (Das leben der Anderen) (2006) | Drama\|Romance\|Thriller | 541 | 4.2153 | 541 |

### 4.2. Các truy vấn bổ trợ (Q2 & Q3)
- **Q2 (Global Popularity Fallback từ `gold/movie_kpi`, `rating_count >= 50`):** Trả về Top 10 phim toàn hệ thống (#1 *Planet Earth II (2016)*: 4.4831 / 1,124 ratings; #2 *Planet Earth (2006)*: 4.4648 / 1,747; #3 *Shawshank Redemption*: 4.4136 / 81,482) — **khớp 100%** với `silver/ratings_enriched` và `top_rated_movies.csv` của CP3/CP4.
- **Q3 (Yearly Trend từ `gold/yearly_summary`):** Xu hướng 25 năm (1995–2019), đỉnh điểm năm 2016 đạt 1,757,440 ratings trên 30,847 phim; năm 2019 đạt 1,200,634 ratings trên 41,429 phim — **khớp 100%** với Silver.
- Evidence JSON/CSV/plan: `serving_q1_top_movies_2019.{json,csv}`, `serving_q2_top_movies_overall.{json,csv}`, `serving_q3_yearly_trend.{json,csv}`, `serving_verification.json`, `plan_serving_q*_gold.txt`.

---

## 5. Benchmark lưu trữ & hiệu năng truy vấn

### 5.1. Benchmark Protocol (Công bằng & Minh bạch)
- **Dataset cố định:** Cùng **25,000,095 dòng** logic của `silver/ratings_enriched` (9 cột) từ snapshot `run_20261021T112109411641Z`.
- **Chuẩn bị bố cục:** `csv_flat` và `parquet_flat` được ghi từ cùng `silver.repartition(8)` (8 file dữ liệu mỗi phương án); `parquet_partitioned` là bố cục Silver phân vùng theo `rating_year` (25 file, 1 file/năm). Ngoài ra đo riêng `gold_yearly_movie_kpi` (pre-aggregated Gold) để đối chiếu độ trễ tầng Serving.
- **Truy vấn & Action:** Cùng truy vấn nghiệp vụ Q1 (lọc `rating_year = 2019`, `has_metadata = true`, `groupBy(movieId, title, genres)`, lọc `rating_count >= 500`, `ORDER BY`, `LIMIT 10`, kết thúc bằng action `.collect()`).
- **Môi trường cố định:** Intel Core i5-13420H (8C/12T), 8 GB RAM (7.80 GB usable), Windows 11, Python 3.11.17, OpenJDK 17.0.18, PySpark 3.5.7, `local[2]`, UTC, `shuffle_partitions=200`, `AQE=true`, `driver_memory=1g (default)`.
- **Warm-up, luân phiên & cache policy:** 1 warm-up mỗi phương án (loại khỏi median) + kiểm tra `assert_results_equal`; 3 vòng đo xoay vòng thứ tự (`csv -> pq_flat -> pq_part`, `pq_flat -> pq_part -> csv`, `pq_part -> csv -> pq_flat`); gọi `spark.catalog.clearCache()` trước mỗi lượt; không cache một bên; assert khớp kết quả ở mọi lượt.

### 5.2. Bảng kết quả đo thực tế (`reports/benchmark_storage.csv`)

#### A. So sánh trên cùng tập Silver (25,000,095 dòng)

| Phương án | Codec & Layout | Bytes / Size (MB) | Số file (TB/file) | Warm-up (s) | Run 1 / 2 / 3 (s) | Median (s) | Storage saving vs CSV | Speedup vs CSV |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| **CSV (flat)** | `none` · 8 files | 2,718,872,833 B (2,592.92 MB) | 8 (324.12 MB) | 49.888 | 44.868 / 37.344 / 34.490 | **37.344 s** | 0.00% | 1.00× |
| **Parquet (flat)** | `snappy` · 8 files | 609,404,298 B (581.17 MB) | 8 (72.65 MB) | 11.062 | 7.461 / 4.833 / 7.030 | **7.030 s** | **−77.59%** | **5.31×** |
| **Parquet (partitioned `rating_year`)** | `snappy` · 25 files | 462,345,457 B (440.93 MB) | 25 (17.64 MB) | 2.752 | 2.821 / 2.974 / 2.987 | **2.974 s** | **−82.99%** | **12.56×** *(2.36× vs Flat)* |

#### B. Đối chiếu tầng Serving (Pre-aggregated Gold — khác kích thước logic với Silver)

| Phương án | Codec & Layout | Bytes / Size (MB) | Số file | Warm-up (s) | Run 1 / 2 / 3 (s) | Median (s) | Speedup tham chiếu |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |
| **Gold `yearly_movie_kpi`** (323,737 rows) | `snappy` · 2 files | 10,416,755 B (9.93 MB) | 2 (4.97 MB) | 0.120 | 0.255 / 0.116 / 0.177 | **0.177 s** | **210.61×** vs CSV · **16.77×** vs Partitioned Silver |

*Công thức đối chiếu:*
- Storage saving Parquet Flat = `(2,718,872,833 − 609,404,298) / 2,718,872,833 × 100 = 77.59%`.
- Storage saving Parquet Partitioned = `(2,718,872,833 − 462,345,457) / 2,718,872,833 × 100 = 82.99%`.
- Speedup Parquet Flat vs CSV = `37.34427 / 7.030072 = 5.31×`.
- Speedup Parquet Partitioned vs CSV = `37.34427 / 2.974057 = 12.56×`; vs Parquet Flat = `7.030072 / 2.974057 = 2.36×`.

### 5.3. Giải thích từ Execution Plan (`explain("formatted")`)
- **`plan_csv_flat.txt`:** `Scan csv`, **`Batched: false`** — phải đọc tuần tự từng dòng văn bản và parse toàn bộ 2.59 GB (25 triệu dòng) trước khi `Filter` và `HashAggregate -> Exchange -> HashAggregate`.
- **`plan_parquet_flat.txt`:** `Scan parquet`, **`Batched: true`** (vectorized reader), `ReadSchema` chỉ đọc 6/9 cột (bỏ `userId`, `timestamp`, `rating_ts_utc`), `PushedFilters: [IsNotNull(rating_year), IsNotNull(has_metadata), EqualTo(rating_year,2019), EqualTo(has_metadata,true)]` → giảm mạnh I/O & CPU parse, đạt **5.31×** speedup và giảm **77.59%** dung lượng.
- **`plan_parquet_partitioned.txt`:** `Scan parquet`, **`Batched: true`**, xuất hiện **`PartitionFilters: [isnotnull(rating_year), (rating_year = 2019)]`** và `ReadSchema` chỉ còn 5 cột trong file (`rating_year` lấy từ tên thư mục). Spark loại bỏ hoàn toàn 24/25 phân vùng năm, chỉ đọc duy nhất 1 file `rating_year=2019` (**26.71 MB** / 1,200,634 dòng = **4.8%** dataset), đạt **12.56×** so với CSV và **2.36×** so với Parquet phẳng. Ngoài ra dung lượng toàn bảng giảm thêm 140 MB so với Parquet phẳng vì tách cột `rating_year` ra đường dẫn và dữ liệu gom cụm theo năm giúp nén dictionary hiệu quả hơn.
- **`plan_gold_serving_bench.txt`:** Không có `HashAggregate`, không có `Exchange` (0 shuffle); chỉ `Scan parquet (9.93 MB) -> ColumnarToRow -> Filter -> Project -> TakeOrderedAndProject`, giúp median giảm xuống **0.177 s**.

### 5.4. Giới hạn phép đo (Báo cáo trung thực)
1. **Local mode (`local[2]`):** Chạy trên 1 máy Windows, chỉ kết luận trong phạm vi môi trường thử nghiệm, không ngoại suy trực tiếp thành benchmark cluster phân tán hay HDFS/S3.
2. **OS page cache:** Không xóa OS page cache giữa các vòng (nhận thấy CSV giảm từ 44.87s ở vòng 1 xuống 34.49s ở vòng 3 khi nóng cache); đã dùng warm-up + xoay vòng thứ tự đo để hạn chế thiên lệch.
3. **Kết hợp format và codec:** So sánh CSV không nén (`none`) với Parquet nén `snappy` là so sánh cấu hình thực tế phổ biến, không cô lập riêng ảnh hưởng của định dạng cột so với nén. Partitioned Parquet cũng khác thêm bố cục thư mục và số file (25 vs 8).

---

## 6. Quality Gate & Rerun Verification

| Kiểm tra | Kết quả | Bằng chứng kiểm chứng |
| --- | --- | --- |
| **Bronze immutability** | **PASS** | SHA-256 & bytes của `ratings.csv` và `movies.csv` đối khớp `manifest.json` cả trước và sau chạy (`bronze_immutable: true`) |
| **Input reconciliation** | **PASS** | Ratings: `25,000,095 = 25,000,095 (accepted) + 0 (rejected) + 0 (exact_dups)`; Movies: `62,423 = 62,423 + 0 + 0` (`quality.json`) |
| **Silver schema, nulls, uniqueness** | **PASS** | `0` null trên mọi cột bắt buộc; `duplicate_key_groups((userId, movieId)) = 0`; `duplicate_key_groups(movieId) = 0`; `joined_rows = 25,000,095`, `unmatched = 0` |
| **Gold grain & KPI reconciliation** | **PASS** | `movie_kpi` (59,047 unique keys), `yearly_movie_kpi` (323,737 unique keys), `yearly_summary` (25 unique years) đều có `SUM(rating_count) = 25,000,095` và `SUM(rating_sum) = 88,346,697.0` khớp tuyệt đối Silver |
| **Anti-double-count (Cross-Gold)** | **PASS** | Roll-up `yearly_movie_kpi` theo `movieId` khớp 100% với `movie_kpi` bằng `exceptAll` (0 dòng lệch trên toàn bộ 59,047 phim) |
| **Liên tục CP3 → CP4 → CP5** | **PASS** | 6 cột chuẩn của `gold/movie_kpi` tái tạo **đúng mã SHA-256** của CP3/CP4: `15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb` |
| **Serving vs Silver** | **PASS** | `serving_verification.json`: Q1 (10/10), Q2 (10/10), Q3 (25/25) đều đạt `EXACT_MATCH` khi đối chiếu theo khóa với Silver |
| **Rerun idempotency** | **PASS** | Chạy 2 lần độc lập trên cùng snapshot (`Run 1: 328.394s`, `Run 2: 324.215s`, mode `overwrite`): số dòng giữ nguyên (không nhân đôi), **7/7 SHA-256 logic khớp tuyệt đối** (`rerun_comparison.json`). Lưu ý thực tế: dung lượng file Parquet `ratings_enriched` chênh nhẹ 0.04% giữa 2 run (`462,160,955 B` vs `462,345,457 B`) do thứ tự ghi nén của task Spark, chứng minh lý do phải so sánh **dữ liệu logic** thay vì raw file bytes |

---

## 7. Quyết định, rủi ro còn lại & chuẩn bị Buổi 13 (Streaming)

### 7.1. Quyết định giữ phương án (KEEP)
- **Giữ nguyên kiến trúc 4 tầng:** Bronze CSV bất biến → Silver Parquet Snappy phân vùng `rating_year` (1 file/năm) → Gold Parquet Snappy không phân vùng (3 bảng KPI) → Serving Spark SQL trên Gold.
- Lý do: giảm 82.99% dung lượng lưu trữ Silver so với CSV, tăng tốc truy vấn lọc theo năm 12.56× trên Silver và 210.61× trên Gold (0.177s), vượt qua 100% quality gate và rerun check.

### 7.2. Rủi ro vận hành còn tồn tại
1. Overwrite trên local filesystem chưa có tính nguyên tử (ACID); nếu job chết giữa chừng có thể để lại thư mục output dở dang.
2. Skew nhẹ ở phân vùng biên `rating_year=1995` (chỉ 3 dòng / 2.5 KB).
3. Chạy trên Spark `local[2]` với 1 GB driver memory (còn cảnh báo spill khi `dropDuplicates` 25M dòng).

### 7.3. Chuẩn bị Buổi 13 (Streaming — Brief Mục 13)
- **Nguồn event tiềm năng:** Luồng sự kiện người dùng đánh giá phim mới theo thời gian thực (`user_rating_events` topic trên Apache Kafka), payload JSON: `{event_id, userId, movieId, rating, event_ts_utc}` (có thể phát sinh từ web/app xem phim hoặc bộ phát giả lập từ tập ratings).
- **Yêu cầu latency:**
  - Near-real-time ingestion (Bronze/Silver micro-batch): **10–60 giây** (Spark Structured Streaming + checkpointing).
  - Cập nhật Gold popularity/yearly KPI: **1–5 phút** (incremental upsert / merge).
  - Serving API gợi ý Top-10 cho người dùng: **P95 ≤ 2 giây** (đọc từ bảng precomputed trong MongoDB/Redis có unique index theo `userId` / `movieId`).
- **Tầng đích & bảo toàn output contract:**
  - Giữ nguyên contract 4 tầng: Kafka events → **Bronze append-only** (partition theo `ingest_date`) → **Silver incremental** (lọc quality + dedup theo business key `(userId, movieId)` với quy tắc giữ event mới nhất theo `event_ts_utc` khi user chấm lại phim) → **Gold incremental update** → **Serving store** (Spark SQL / MongoDB upsert).

---

## 8. Danh mục bằng chứng (Evidence Artifacts)

- Mã nguồn CP5: `src/storage_pipeline.py`, `src/serve_query.py`, `src/benchmark_storage.py` (CP4 `src/pipeline.py` giữ nguyên không thay đổi).
- Báo cáo & hướng dẫn: `reports/checkpoint5.md`, `reports/slides_checkpoint5.md`, `reports/BigData_DoAn5_Checkpoint5_Report_Nhom5.pptx`, `reports/benchmark_storage.csv`, `docs/huong_dan_checkpoint5.md`.
- Thư mục evidence nhỏ (tracked trong Git): `docs/evidence/checkpoint5/run_20261021T112109411641Z/`
  - `summary.json`, `summary_first_run.json`, `rerun_comparison.json`, `quality.json`
  - `schemas.txt`, `tree_layout.txt`, `samples/*.csv`
  - `serving_q1_top_movies_2019.{json,csv}`, `serving_q2_top_movies_overall.{json,csv}`, `serving_q3_yearly_trend.{json,csv}`, `serving_verification.json`
  - `benchmark_storage.csv`, `benchmark_summary.json`
  - `plan_csv_flat.txt`, `plan_parquet_flat.txt`, `plan_parquet_partitioned.txt`, `plan_gold_serving_bench.txt`, `plan_serving_q1_gold.txt`, `plan_serving_q2_gold.txt`, `plan_serving_q3_gold.txt`, `plan_silver_join.txt`, `plan_gold_movie_kpi.txt`, `plan_gold_yearly_movie_kpi.txt`
