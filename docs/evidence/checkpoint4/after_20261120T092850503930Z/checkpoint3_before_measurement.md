# Checkpoint 3 MovieLens Spark Processing Pipeline

Trạng thái: **success**. Phạm vi: **FULL MovieLens 25M**.
Đây là số liệu của lần chạy 2026-11-19T04:11:48.060223+00:00, không phải số liệu điền sẵn.

## Slide 1 Thông tin nhóm
Nhóm và thành viên: điền theo danh sách chính thức.
Repo: https://github.com/khoela/movielens-bigdata
Commit bàn giao: điền sau khi commit.

## Slide 2 Pipeline architecture
Snapshot: `C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata\data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z`.
CSV có schema -> kiểm tra và cách ly invalid -> loại trùng hoàn toàn ->
kiểm tra uniqueness -> clean Parquet -> left join -> enriched Parquet ->
tổng hợp các lượt đánh giá matched -> movie_stats Parquet và preview CSV.
Input: 2 CSV, 681,299,086 bytes.

## Slide 3 Input schema và transformations
Grain ratings: một lượt đánh giá, business key mong đợi (userId, movieId).
Grain movies: một phim, key movieId.
Schema: xem schemas.txt trong thư mục evidence.

| Dataset | Input | Invalid | Valid trước dedup | Trùng hoàn toàn bị loại | Clean |
| --- | ---: | ---: | ---: | ---: | ---: |
| ratings | 25000095 | 0 | 25000095 | 0 | 25000095 |
| movies | 62423 | 0 | 62423 | 0 | 62423 |

Transform: lọc invalid, dropDuplicates trên toàn bộ cột nghiệp vụ,
trim title/genres, đổi timestamp Unix sang UTC và tạo rating_year.
Ratings phải thuộc 0.5, 1.0, ..., 5.0; ID dương; timestamp > 0 và <= thời điểm ingest.
Nếu sau exact dedup vẫn có nhiều record cùng key thì dừng, không chọn tùy ý.
Các chỉ số vi phạm quy tắc có thể chồng lấp; không cộng chúng để tính invalid.

## Slide 4 Join và chất lượng
Left join ratings với movies theo movieId, quan hệ many-to-one.
Duplicate key groups phía movies sau dedup: 0.
Duplicate pair groups phía ratings sau dedup: 0.
Before left: 25000095; before right: 62423.
After join: 25000095; matched: 25000095.
Unmatched: 0 (0.000000%).
Policy: giữ mọi rating hợp lệ trong enriched với cờ has_metadata,
lưu unmatched riêng; KPI và preview xếp hạng chỉ dùng matched.

## Slide 5 Aggregation và output
Group keys: movieId, title, genres. Grain: một phim có ít nhất một rating matched.
Metrics: rating_count=count(*), avg_rating=avg(rating), user_count=countDistinct(userId).
Số phim trong movie_stats: 59047.
Tổng rating_count: 25000095, phải bằng matched_rows=25000095.
Ngưỡng xếp hạng: rating_count >= 50.
Số phim đủ ngưỡng: 13176.
Câu hỏi: phim nào được đánh giá nhiều, phim nào có điểm cao với đủ lượt đánh giá?
Đây là KPI cho phân tích/fallback sau này, chưa phải Top-10 cá nhân hóa bằng ALS.
Output root: `C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata\output\checkpoint3\run_20261021T112109411641Z`. Format chính: Parquet. Write mode: overwrite theo snapshot.
Preview: top_rated_movies.csv và most_rated_movies.csv trong evidence.

## Slide 6 Baseline explain và next action
Runtime: 652.743 giây.
Phạm vi đo: khởi động Spark, kiểm tra hash input, quality, transform, join,
ghi và đọc lại output, kiểm tra KPI, tạo preview và hash KPI; không gồm spark.stop().
Input bytes: 681299086.
Input partitions: {'ratings_input': 6, 'movies_input': 1}.
Environment: {"python": "3.11.17", "os": "Windows-10-10.0.26200-SP0", "spark": "3.5.7", "java": "17.0.18", "master": "local[2]", "timezone": "UTC", "shuffle_partitions": "200", "adaptive_enabled": "true", "auto_broadcast_threshold": "10485760b", "driver_memory": "1g (default)"}.
Execution plan: explain_join.txt và explain_aggregation.txt, dùng explain(formatted).
Đọc các node Exchange / SortMergeJoin / BroadcastHashJoin thực tế trong các file này.
Đây là plan của DataFrame ở các stage trước khi ghi, không phải toàn bộ event log thực thi.
Không thêm cache, repartition hoặc broadcast hint. Spark có thể tự chọn AQE/broadcast.
Rerun check: {"comparable_previous_success": true, "quality_counts_equal": true, "movie_stats_equal": true, "result": "PASS"}.
Hash movie_stats: 15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb.
Blocker: không có lỗi chặn trong lần chạy thành công này; ghi thêm vấn đề thực tế nếu có.
Next actions: điền owner và deadline sau khi nhóm thống nhất.
1. Chạy lại cùng snapshot/config/code để đối chiếu rerun.
2. Hoàn thiện slide bằng evidence thật và chốt commit.
3. Buổi 9–10: khảo sát shuffle/partition, tối ưu rồi so với baseline.

## Evidence
Thư mục: `C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata\docs\evidence\checkpoint3\run_20261021T112109411641Z`.
quality.json, summary.json, schemas.txt, pipeline.log,
explain_join.txt, explain_aggregation.txt, top_rated_movies.csv,
most_rated_movies.csv, unmatched_sample.csv.
