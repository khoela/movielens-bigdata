# Hướng dẫn hoàn thiện đồ án 3 MovieLens theo 6 slide

Tài liệu này bám theo `BigData_DoAn3_Checkpoint3_Report_Template.pptx`.
Nhóm tiếp tục từ Checkpoint 2: Python ingestion, raw CSV, manifest, Spark local[2].
Mục tiêu là chạy pipeline từ raw đến bảng KPI, có bằng chứng chất lượng và baseline.

Mã bổ sung đã được thử với dữ liệu tổng hợp nhỏ. Số liệu 25 triệu ratings và runtime
trên Windows phải lấy từ lần chạy thực tế của nhóm. Không dùng dữ liệu thử để điền báo cáo toàn bộ MovieLens 25M.

## 1 Chuẩn bị file và môi trường

Giải nén bộ mã vào `C:\movielens-bigdata`, để các file nằm đúng vị trí:

| File bổ sung | Vai trò |
| --- | --- |
| `src/pipeline.py` | Entry point điều phối các bước Spark |
| `src/quality_report.py` | Các hàm kiểm tra và ghi evidence |
| `docs/huong_dan_checkpoint3.md` | Hướng dẫn đang đọc |
| `README_CHECKPOINT3.md` | Phần hướng dẫn ngắn để ghép vào README chính |
| `gitignore_checkpoint3.txt` | Các quy tắc cần thêm vào .gitignore |

Hai file Python là phần bổ sung; các chương trình checkpoint 2 vẫn dùng được.
Mở PowerShell ở thư mục dự án:

```powershell
cd C:\movielens-bigdata
conda activate movielens
python --version
java -version
python -m pip install -r requirements.txt
python src\env_check.py
```

Môi trường dự án là Python 3.11, Java 17, PySpark 3.5.7. Nếu Java đang nhận phiên bản
khác, thực hiện phần chọn Java trong môi trường Conda ở README checkpoint 2.
Không cần nâng PySpark để thực hiện bài này.

Xác nhận snapshot có manifest và hai CSV:

```powershell
Test-Path "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z\manifest.json"
Test-Path "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z\ml-25m\ratings.csv"
Test-Path "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z\ml-25m\movies.csv"
```

Cả ba phải trả về `True`. Nếu dùng một snapshot khác, thay đường dẫn ở tất cả
lệnh chạy bằng snapshot đó. Không đọc wildcard gom cả bốn run.

## 2 Chạy pipeline trước khi điền slide

Chạy từ thư mục gốc. Đây là một entry point xử lý toàn bộ hai file của snapshot:

```powershell
python src\pipeline.py --snapshot "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z" --min-ratings 50
```

Không thêm `--demo` cho lần chạy báo cáo. Chế độ mặc định kiểm tra đúng input
25.000.095 ratings và 62.423 movies, rồi kiểm tra nội dung raw khớp SHA-256 trong manifest.
Số dòng clean/output có thể khác input; dùng số pipeline thực sự ghi nhận.

Console có các mốc `[START]`, `[INPUT]`, `[CLEAN]`, `[JOIN]`, `[AGG]`,
`[BASELINE]`, `[RERUN]`, `[SUCCESS]`. Chỉ dùng lần chạy có `[SUCCESS]`
và `summary.json` chứa `"status": "success"` làm evidence.

Sau khi thành công, chạy lại **nguyên lệnh trên** để kiểm tra rerun.
Lần thứ hai ghi đè output của cùng snapshot, đối chiếu quality counts và hash
bảng KPI theo thứ tự movieId. Cùng input/config/code/environment phải có `[RERUN] PASS`.
Kết quả khác điều kiện so sánh sẽ được ghi là FIRST RUN OR BASELINE CHANGED.

Output của snapshot này nằm trong:

```text
output/checkpoint3/run_20261021T112109411641Z/
docs/evidence/checkpoint3/run_20261021T112109411641Z/
reports/checkpoint3.md
```

Pipeline không ghi sửa raw. Output chính là các thư mục Parquet, có thể chứa nhiều
file `part-...parquet`; đó là định dạng output bình thường của Spark.

Đọc báo cáo và mở thư mục evidence:

```powershell
Get-Content reports\checkpoint3.md -Encoding UTF8
Invoke-Item docs\evidence\checkpoint3\run_20261021T112109411641Z
```

## 3 Slide 1 Checkpoint 3 Spark Processing Pipeline

Điền tên nhóm, bốn thành viên và ngày chạy/báo cáo thực tế theo danh sách chính thức.
Danh sách ở checkpoint 2: Lê Văn Đăng Khoa, Nguyễn Cửu Quốc Bảo,
Nguyễn Đình Thi, Nguyễn Đình Hữu Phúc.

Tên đề tài: **Hệ thống gợi ý phim cá nhân hóa ở quy mô lớn**.

Mục tiêu có thể dùng trên slide:

> Xây dựng pipeline Spark xử lý MovieLens 25M từ raw CSV đến dữ liệu sạch
> và thống kê theo phim, có kiểm chứng chất lượng, join và baseline chạy local.

Không điền ngày ingest 21/10 thay cho ngày thực hiện checkpoint 3.
Ngày ingest dùng để xác định nguồn, ngày báo cáo là thời điểm thực hiện bài.

Lời trình bày gợi ý: “Checkpoint 2 đã hoàn thành ingestion và kiểm tra raw.
Checkpoint 3 bổ sung xử lý dữ liệu, join, tổng hợp, output và bằng chứng kiểm tra.”

## 4 Slide 2 Pipeline architecture

Vẽ bằng Shapes trong PowerPoint, theo các bước đang có trong code:

1. **Input:** ratings.csv và movies.csv, lấy từ một snapshot đã có manifest.
2. **Read/schema:** schema số rõ ràng; timestamp nguồn là Unix giây.
3. **Transform:** kiểm tra invalid, cách ly record lỗi, dedup, trim, đổi thời gian UTC.
4. **Join:** ratings left join movies theo movieId, đo unmatched và kiểm tra row count.
5. **Aggregate:** tổng hợp các rating matched theo phim.
6. **Output:** clean/enriched/movie_stats Parquet, CSV preview và quality/baseline report.

Nếu slide chật, bố trí hai hàng, mỗi hàng ba khối. Đặt nhánh nhỏ “invalid / unmatched”
đi đến output cách ly tương ứng để thể hiện dữ liệu lỗi được theo dõi.

| Vùng trong template | Nội dung điền |
| --- | --- |
| Input | GroupLens MovieLens 25M, 2 CSV, snapshot run_20261021T112109411641Z |
| Processing | Spark 3.5.7 local[2], schema, clean, dedup, UTC, left join, aggregation |
| Output | Parquet và evidence theo snapshot, báo cáo reports/checkpoint3.md |

Chỉ đưa thành phần đã chạy. Chưa đưa ALS/API/dashboard vào phần kiến trúc đã triển khai.

## 5 Slide 3 Input schema và transformations

Phần **Input contract**:

| Dataset | Grain | Key mong đợi | Kiểu dữ liệu chính |
| --- | --- | --- | --- |
| ratings.csv | Một người dùng đánh giá một phim | userId và movieId | int, int, double, long |
| movies.csv | Một phim | movieId | int, string, string |

`timestamp` đầu vào là Unix giây; output bổ sung `rating_ts_utc: timestamp`
và `rating_year: int`. `_corrupt_record` chỉ phục vụ phát hiện lỗi đọc CSV,
không phải cột nghiệp vụ của clean layer.

Phần **Transformations** nên điền bốn bước và lý do:

1. **Filter invalid:** khóa dương và không null; rating thuộc tập 0.5 đến 5.0,
   bước 0.5; timestamp > 0 và không vượt thời điểm ingest; title/genres không trống.
   Cách ly dòng lỗi, tránh ảnh hưởng thống kê và dữ liệu đầu vào mô hình sau này.
2. **Dedup:** chỉ loại record giống nhau hoàn toàn trên các cột nghiệp vụ.
   Không chọn tùy ý khi cùng key có nội dung khác nhau. Code dừng nếu còn xung đột key.
3. **Normalize:** trim title và genres để hạn chế khác biệt do khoảng trắng.
   `(no genres listed)` là giá trị hiện hữu của dataset, không tự xem là null/lỗi.
4. **Derive time:** đổi Unix giây sang thời gian UTC và tạo năm đánh giá.
   Múi giờ của Spark được cố định là UTC để tái chạy nhất quán.

Phần **Quality delta** lấy từ `summary.json`, trường `ratings`:

| Ô trên slide | Trường dữ liệu cần lấy |
| --- | --- |
| Input rows | ratings.input_rows |
| Valid rows sau cleaning/dedup | ratings.clean_rows |
| Rejected/invalid | ratings.invalid_rows |
| Bổ sung ghi chú dedup | ratings.exact_duplicates_removed |

Đối soát: `input_rows = invalid_rows + exact_duplicates_removed + clean_rows`.
Thực hiện tương tự cho movies. Không gộp trùng đã loại vào “invalid” mà không giải thích.

**Evidence cần chèn:** phần schema trong `schemas.txt`; bảng counts trong
`reports/checkpoint3.md`; một đoạn code filter hoặc derive ngắn.
Các `null_*` trong `quality.json` là null sau parse kiểu, vì vậy có thể bao gồm
chuỗi nguồn không chuyển được thành số. Các nhóm lỗi có thể chồng lấp;
`invalid_rows` mới là số dòng lỗi tổng thể không đếm lặp.

## 6 Slide 4 Join và data quality

Điền **Join contract**:

| Trường | Nội dung |
| --- | --- |
| Join type | Left join |
| Join key | movieId |
| Unique side | clean_movies.movieId |
| Expected relationship | Many ratings to one movie |
| Grain sau join | Một lượt đánh giá kèm thông tin phim |

Code chính:

```python
joined = clean_r.join(
    clean_m.withColumn("has_metadata", F.lit(True)),
    "movieId",
    "left"
)
```

Cờ `has_metadata` giúp phân biệt phim không match, thay vì suy ra từ một cột có thể null.

Điền số từ `summary.json`:

| Ô trên slide | Trường |
| --- | --- |
| Before left | ratings.clean_rows |
| Before right | movies.clean_rows |
| After join | join.joined_rows |
| Unmatched | join.unmatched_rows |
| Rate | join.unmatched_rate_pct |
| Duplicate key check | movies.duplicate_key_groups |

**Policy:** giữ rating hợp lệ trong `ratings_enriched`, gắn cờ `has_metadata`;
rating không match được ghi riêng vào `unmatched_ratings`. Bảng KPI chỉ dùng
matched records để không xếp hạng phim thiếu thông tin.

Đối soát:

```text
joined_rows = clean_ratings_rows
matched_rows + unmatched_rows = joined_rows
movies.duplicate_key_groups = 0
```

`duplicate_key_groups` là số nhóm khóa có nhiều hơn một dòng sau dedup, khác với
số record trùng hoàn toàn đã loại. Nếu có nhiều record cùng movieId nhưng khác
metadata, pipeline dừng trước join để nhóm quyết định cách xử lý.

**Evidence cần chèn:** quality.json hoặc log `[JOIN]`, bảng row counts,
`unmatched_sample.csv` khi có unmatched. Nếu unmatched bằng 0 thì ghi 0 và chèn
kết quả kiểm tra; không tạo ví dụ lỗi giả.

Lưu ý: sample checkpoint 2 lấy 100 dòng mỗi CSV độc lập. Không dùng unmatched của
sample đó để kết luận full dataset bị thiếu metadata.

## 7 Slide 5 Aggregation và output

Điền câu hỏi nghiệp vụ:

> Phim nào có nhiều lượt đánh giá, và phim nào có điểm trung bình cao với đủ
> lượt đánh giá để làm cơ sở phân tích và xây dựng phương án gợi ý theo độ phổ biến?

| Ô trên slide | Nội dung |
| --- | --- |
| Group key | movieId, title, genres |
| Metrics | rating_count, avg_rating, user_count |
| Output grain | Một phim có ít nhất một rating matched |
| Format | Parquet; CSV chỉ là preview nhỏ |
| Path | output/checkpoint3/run_20261021T112109411641Z/movie_stats |
| Write mode | overwrite, giới hạn trong output của snapshot đang chọn |

Code có thể chèn:

```python
stats = (
    enriched.filter(F.col("has_metadata"))
    .groupBy("movieId", "title", "genres")
    .agg(
        F.count("*").alias("rating_count"),
        F.avg("rating").alias("avg_rating"),
        F.countDistinct("userId").alias("user_count")
    )
)
```

Đối soát bắt buộc: tổng `rating_count` phải bằng `join.matched_rows`.
Số phim trong output không mặc định bằng 62.423 vì không phải phim nào cũng có rating.

**Hai preview có ý nghĩa khác nhau:**

- `most_rated_movies.csv`: tối đa 20 phim nhiều lượt đánh giá nhất.
- `top_rated_movies.csv`: tối đa 20 phim có điểm cao nhất trong số phim có
  ít nhất 50 lượt đánh giá. Khi bằng điểm, ưu tiên số lượt đánh giá rồi movieId.

Ngưỡng 50 là quyết định minh họa của pipeline, không phải yêu cầu của dataset
hay ngưỡng đã được tối ưu. Ghi rõ ngưỡng nếu nhóm dùng khác.

**Evidence cần chèn:** mở preview CSV trong Excel, lấy 5–10 dòng thật đưa vào
slide; schema movie_stats trong schemas.txt; đường dẫn output và đoạn groupBy.
Giữ đủ độ chính xác trong Parquet; có thể chỉ định dạng hiển thị điểm 2–3 chữ số thập phân trên slide.

Đây là thống kê chung theo phim, chưa phải danh sách Top-10 cá nhân hóa cho một userId.

## 8 Slide 6 Baseline explain và next action

Lấy `runtime_seconds`, `input_size_bytes`, `partitions` và `environment` từ summary.json.
Ghi rõ runtime của lần chạy nào, ví dụ lần đầu hoặc rerun, và giữ cố định snapshot.
Các lượt chạy kế tiếp có thể khác thời gian do cache hệ điều hành; không kết luận
đó là tác dụng tối ưu Spark nếu không có thiết kế benchmark tương ứng.

| Nội dung | Evidence |
| --- | --- |
| Runtime | runtime_seconds trong summary.json, mốc [BASELINE] |
| Input size | input_size_bytes, là tổng byte của hai CSV |
| Partitions | partitions.ratings_input và partitions.movies_input |
| Environment | Python, Java, Spark, OS, master, timezone, driver memory |
| Shuffle configuration | environment.shuffle_partitions |
| Explain | explain_join.txt và explain_aggregation.txt |
| Rerun | rerun_check.result = PASS sau lần chạy tương đương |

`ratings_input` và `movies_input` là partition ở đầu vào. `shuffle_partitions`
là cấu hình shuffle, không được viết hai khái niệm này thành một số duy nhất.

Tìm các node quan trọng trong plan bằng PowerShell:

```powershell
Select-String -Path "docs\evidence\checkpoint3\run_20261021T112109411641Z\explain_*.txt" -Pattern "Exchange|SortMergeJoin|BroadcastHashJoin|HashAggregate"
```

Giải thích theo nội dung **thực sự xuất hiện**:

- Exchange: chuyển/phân phối dữ liệu giữa partition.
- HashAggregate: thực hiện tổng hợp theo nhóm.
- SortMergeJoin hoặc BroadcastHashJoin: chiến lược join Spark đã chọn.

Code không thêm cache/persist, repartition hay broadcast hint. Spark vẫn có thể
tự chọn broadcast hoặc AQE theo mặc định; quan sát plan thực tế, không khẳng định
pipeline không có broadcast chỉ vì code không viết `broadcast()`.

Phạm vi runtime gồm khởi động Spark, kiểm tra hash input, quality, transformations,
join, ghi/đọc lại output, kiểm tra KPI, tạo preview và hash bảng KPI.
Không gồm tải ZIP/ingestion hay spark.stop(). Đây là baseline của pipeline có
evidence, nên lần so sánh sau cũng cần đo phạm vi tương đương.

**Current blocker:** ghi vấn đề thực tế. Nếu đã chạy thành công và không có lỗi
chặn, có thể ghi “Không có lỗi chặn; hiện mới kiểm chứng trên Spark local”.
Không điền kết luận này nếu lần chạy còn FAILED.

**Next action:** nhóm điền owner và deadline cụ thể:

| Việc tiếp theo | Owner | Deadline |
| --- | --- | --- |
| Xác nhận rerun, quality và output trên full input | Điền người phụ trách | Điền ngày |
| Hoàn thiện evidence, slide và README | Điền người phụ trách | Điền ngày |
| Buổi 9–10: tối ưu từ baseline hiện có | Điền người phụ trách | Điền ngày |

## 9 Hoàn thiện README và commit

Ghép nội dung README_CHECKPOINT3.md vào cuối README.md hiện có, cập nhật tiêu đề
và trạng thái dự án để người đọc biết cả checkpoint 2 và 3. Thêm các dòng trong
gitignore_checkpoint3.txt vào .gitignore. Không commit raw, ZIP hoặc toàn bộ Parquet.

Đưa file PowerPoint hoàn thiện vào `docs/Checkpoint3_MovieLens_Report.pptx`.
Lưu evidence là log/report/preview nhỏ, còn full output để local và tái tạo bằng code.

```powershell
git status --short
git add src/pipeline.py src/quality_report.py README.md .gitignore
git add docs/huong_dan_checkpoint3.md docs/Checkpoint3_MovieLens_Report.pptx
git add reports/checkpoint3.md docs/evidence/checkpoint3/run_20261021T112109411641Z
git diff --cached --stat
git commit -m "checkpoint-3: spark processing pipeline"
git rev-parse --short HEAD
```

Kiểm tra danh sách staged chỉ gồm các file dự kiến trước khi commit.
Dùng hash commit vừa tạo ở slide 6. Nếu cập nhật hash lên slide rồi commit lại,
hash mới sẽ thay đổi; có thể ghi hash commit pipeline đã được báo cáo làm mốc tham chiếu.

`git push` dùng khi nhóm sẵn sàng cập nhật nhánh remote theo quy trình hiện có.

## 10 Checklist hoàn thành

- Một lệnh chạy được full raw đến output, summary.status là success.
- Có ít nhất ba transformations có giải thích.
- Có kiểm tra duplicate key, matched/unmatched và row counts của join.
- Có bảng KPI và đối soát tổng rating_count.
- Có schema, null/invalid/duplicate metrics, output preview.
- Có runtime, input size, môi trường và execution plan.
- Chạy lại cùng điều kiện có rerun PASS.
- Sáu slide lấy số liệu từ cùng snapshot/lần chạy được ghi rõ.
- README chỉ dẫn tải/ingest nguồn vì raw không có trên GitHub.
- Mỗi thành viên giải thích được phần mình phụ trách.

## 11 Khi gặp lỗi

| Hiện tượng | Cách kiểm tra tiếp |
| --- | --- |
| Không tìm thấy manifest | Kiểm tra lại --snapshot và ba lệnh Test-Path |
| Raw không khớp manifest | Chạy lại kiểm tra checksum; không sửa hash để bỏ qua lỗi |
| Input count không đúng 25M | Kiểm tra có chọn nhầm sample, file thiếu hoặc snapshot khác không |
| Key còn trùng sau dedup | Xem record xung đột, thống nhất quy tắc trước khi thay code |
| top_rated_movies.csv chỉ có header | Xem eligible_movies; có thể chưa có phim đạt min-ratings, đặc biệt với dữ liệu thử |
| Có WARN winutils/native Hadoop nhưng cuối cùng SUCCESS | Giữ log; dùng trạng thái cuối để xác định kết quả |
| Ghi Parquet thất bại với NativeIO/Windows hoặc winutils | Đây là lỗi môi trường ghi file Hadoop/Spark trên Windows; giữ stack trace để sửa đúng phiên bản Java/Hadoop trước khi chạy lại |

Checkpoint 2 đọc/đếm CSV thành công chưa tự chứng minh thao tác ghi Parquet đã chạy
trên Windows. Nếu gặp lỗi ghi, dùng error trong summary.json và phần cuối traceback
để chẩn đoán. Không cài ngẫu nhiên các bản winutils không rõ nguồn.

## 12 Tài liệu Spark đối chiếu

- [CSV Spark 3.5.7](https://spark.apache.org/docs/3.5.7/sql-data-sources-csv.html)
- [Parquet Spark 3.5.7](https://spark.apache.org/docs/3.5.7/sql-data-sources-parquet.html)
- [DataFrame.explain Spark 3.5.7](https://spark.apache.org/docs/3.5.7/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.explain.html)
