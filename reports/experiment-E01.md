# E01 — Bỏ distinct dư thừa khi tính user_count

Trạng thái: **đã phân tích baseline; chưa có kết quả FULL after; chưa quyết định KEEP/REVERT**.

## Baseline đã nhận

- Batch: `baseline_20261119T034316325631Z`.
- Commit: `214d333640f75b02a981f4b15e4c86500929db30`; tracked working tree sạch lúc bắt đầu.
- Snapshot: `run_20261021T112109411641Z`, FULL MovieLens 25M, 681,299,086 bytes.
- Python 3.11.17, Java 17.0.18, Spark 3.5.7, Windows, `local[2]`.
- Driver memory mặc định 1g; shuffle partitions 200, AQE true, broadcast threshold 10MiB, UTC.
- 1 warm-up 554.126s loại khỏi thống kê; 3 lần đo 511.849s / 635.156s / 652.743s.
- Median **635.156s**, min–max **511.849–652.743s**; khoảng dao động **140.894s**.
- Cùng chính sách ghi trong batch: cắm sạc, đóng tác vụ nặng, 1 warm-up mỗi cấu hình, không xóa OS cache. Đây là mô tả người chạy cung cấp, không phải xác minh OS cache hay tải nền tự động.

## Correctness của baseline

Cả ba summary đều success, quality/join/KPI/schema khớp nhau. Input hash và quality/join/KPI khớp checkpoint3_before_measurement.

| Assertion | Giá trị baseline |
| --- | ---: |
| Ratings input/clean/join/matched | 25,000,095 |
| Movies input/clean | 62,423 |
| Invalid/null violations, duplicates, unmatched | 0 |
| movie_stats rows | 59,047 |
| Tổng rating_count | 25,000,095 |
| Phim >=50 ratings | 13,176 |

movie_stats SHA256: `15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb`.
Schema SHA256: `9b1eb69f781ba732bc4dbf3f1d52e30c9e17e737a2f875f4b0b92baf2414f11e`.

## Observation và bottleneck ưu tiên

Bằng chứng: từng `run_0*/stages.csv` và SQL execution **14** trong `sql-executions.json` của batch baseline. SQL14 ghi `movie_stats`; stages 44,46,49 thuộc execution này. Final adaptive plan có hai Exchange, group trung gian chứa `userId`, và `partial_count(distinct userId)`.

| Lần đo | Tổng stage wall SQL14 (s) | Shuffle write SQL14 (MB) | Disk spill SQL14 (MB) |
| --- | ---: | ---: | ---: |
| run_01 | 149.361 | 623.809 | 557.313 |
| run_02 | 210.726 | 623.809 | 558.267 |
| run_03 | 188.661 | 623.809 | 558.267 |

MB = 1,000,000 bytes. Tổng stage wall không phải SQL wall hay end-to-end runtime và không cộng giữa các execution để suy ra critical path. Số task thành công ở ba stage lần lượt 5,10,2; không có bằng chứng cho claim có 200 task nhỏ ở đây, mặc dù cấu hình shuffle là 200. AQE đã coalesce.

Median tổng stage wall SQL14 là 188.661s; bước dedup clean_ratings SQL4 cũng đáng kể (median 142.181s), nhưng E01 chỉ tác động aggregation. Không kết luận distinct là nguyên nhân duy nhất của toàn bộ runtime hoặc giải thích được dao động giữa các run.

## Chứng minh tương đương và một thay đổi

1. Clean ratings loại null/invalid userId và kiểm tra uniqueness `(userId,movieId)`, dừng nếu vi phạm.
2. Clean movies kiểm tra unique `movieId`, dừng nếu vi phạm; join many-to-one giữ cardinality.
3. Vì vậy mỗi phim có tối đa một dòng cho mỗi userId trong phần matched; lọc matched không tạo bản sao.
4. Trong mỗi group `(movieId,title,genres)`, `countDistinct(userId) == count(*)`.

Đổi duy nhất biểu thức tính `user_count`: `F.countDistinct("userId")` → `F.count("*")`. Giữ nguyên rating_count, avg_rating, group keys, input, chất lượng, dedup, uniqueness, join và output contract. Dòng mô tả metric trong report được sửa cho khớp implementation.

Đây là phép biến đổi chính xác nhờ invariant đã kiểm tra, không phải đếm xấp xỉ. Nếu sau này cho phép một người đánh giá cùng phim nhiều lần hoặc join nhân bản dòng, phải đánh giá lại phép tối ưu này.

## Hypothesis viết trước after

Nếu aggregation movie_stats tốn nhiều shuffle/spill vì countDistinct buộc xử lý thêm userId trong group trung gian, thì thay bằng count(*) sau khi uniqueness đã được xác thực sẽ loại bỏ nhánh distinct, giảm shuffle write và spill của execution ghi movie_stats, đồng thời giảm median runtime, trong khi quality, join counts, schema, các KPI và digest movie_stats giữ nguyên.

Expected signal:

- Plan aggregation không còn distinct-user intermediate grouping và có ít Exchange hơn.
- Shuffle write và disk spill của SQL ghi movie_stats giảm; stage IDs có thể đổi nên đối chiếu theo output path/plan, không gán cố định stages44/46/49 cho after.
- Median end-to-end giảm nếu phần công việc được loại bỏ có ảnh hưởng đủ lớn; chưa điền phần trăm dự đoán như kết quả.
- Các assertions đều PASS.

## Controls và công cụ đo

Giữ nguyên local[2], memory, Spark/Python/Java, shuffle=200, AQE=true, broadcast threshold, timezone, input hashes, min_ratings=50, output paths, timer, event logging, 1 warm-up và 3 measured runs. Không thêm cache/repartition/hint. Giữ cùng điều kiện nguồn điện/tác vụ nền/OS cache giữa hai đợt.

Runner được mở rộng bằng `--experiment unique-user-count` để cho phép đúng thay đổi code đã khai báo. Đảo lại hai thay đổi trong pipeline phải phục hồi **đúng SHA256 source baseline**; quality_report.py phải không đổi. Mọi khác biệt input/resources/config, thêm source edit, hoặc khác correctness đều bị từ chối. Mở rộng runner nằm ngoài timer pipeline; logic xử lý event log và phép đo không thay đổi.

## After và decision — bổ sung sau khi đo FULL

- Candidate commit/tag: điền commit/tag trên máy Windows sau khi áp dụng E01.
- After batch: CHƯA CÓ.
- Run1/2/3, median, min–max: CHƯA ĐO FULL.
- Before/after runtime, shuffle/spill và plan: CHƯA ĐỐI CHIẾU FULL.
- Correctness after: CHƯA XÁC MINH FULL.
- Decision: PENDING.

Chỉ KEEP sau khi correctness PASS và số đo đủ thuyết phục. Nếu cải thiện nhỏ so với dao động 140.894s của baseline, xem lại phân bố và đo xác nhận baseline/after trước khi kết luận. Không biến khoảng dao động thành ngưỡng thống kê cố định, cũng không chọn run nhanh nhất.

Giới hạn: đo local trên một máy; 3 lần mỗi cấu hình; OS cache/tải nền/nhiệt độ có thể ảnh hưởng; còn bottleneck dedup và uniqueness; chưa có cơ sở khái quát cho cluster hoặc data lớn gấp10.

Tài liệu Spark: https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.functions.count.html và https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.functions.count_distinct.html . Kết luận tương đương ở đây dựa thêm trên các invariant của pipeline đã nêu, không phải quy tắc thay distinct bằng count cho mọi dataset.
