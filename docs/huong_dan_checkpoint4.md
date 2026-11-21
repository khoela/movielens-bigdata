[text](../../../../../Downloads/Checkpoint4_E01_UserCount/docs/checkpoint4_E01.md)# Checkpoint 4 — benchmark và tối ưu MovieLens

## 1. Tiếp nối các đồ án trước

- Đồ án 2: ingest MovieLens, giữ snapshot, manifest và checksum để tái lập input.
- Đồ án 3: Spark đọc CSV có schema → kiểm tra chất lượng → dedup → clean Parquet → left join → enriched Parquet → movie_stats và preview. Pipeline đã chạy full và rerun PASS.
- Đồ án 4: đo pipeline đó, tìm một bottleneck bằng evidence, thử một thay đổi, đo lại và kiểm tra kết quả vẫn đúng. Kết luận KEEP/REVERT dựa trên số đo.

Hai runtime cũ 256.977s và 217.231s là hai lần chạy CP3, chưa chứng minh tối ưu. Chúng không thay cho bộ baseline CP4 ≥3 lần trong điều kiện được ghi rõ.

## 2. Chuẩn bị trên Windows

Giải nén gói bổ sung vào thư mục repo đang có, để có `src/benchmark_pipeline.py` cạnh `src/pipeline.py`. Script bổ sung không chỉnh code pipeline. Kiểm tra lại môi trường đã chạy CP3:

```powershell
Set-Location "C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata"
conda activate movielens
python --version
java -version
git status
Test-Path .\src\pipeline.py
Test-Path .\src\quality_report.py
Test-Path .\src\benchmark_pipeline.py
```

Ba Test-Path phải trả True. Nếu có lỗi ở bước nào, dừng ở bước đó. Không cần tải lại dataset hoặc chạy lại ingest.

Nếu phiên PowerShell mới chưa nhận cấu hình Hadoop đã dùng ở CP3:

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
```

Chỉ dùng đường dẫn Hadoop thực tế trên máy. Không thay Python/Java/Spark hoặc nâng RAM/cores giữa baseline và after. Cắm sạc, giữ power mode cố định, đóng tác vụ nặng và tránh OneDrive đồng bộ trong cả hai đợt đo. Ghi đúng trạng thái máy thay vì chép một mô tả không đúng.

Trong `.gitignore`, bổ sung các dòng còn thiếu:

```gitignore
data/raw/
incoming/
logs/
output/
```

Không ignore toàn bộ `docs/evidence/` hoặc `reports/`. Raw/Parquet/event logs lớn giữ local; commit các summary/CSV/plan để người khác kiểm tra.

## 3. Chốt baseline

Xem `git status` trước. Nếu có thay đổi CP3 chưa lưu, commit phần đó riêng trước; không bỏ thay đổi bằng reset/restore. Nếu cần đồng bộ GitHub, làm khi working tree sạch bằng `git pull --ff-only`; nếu bị từ chối thì xử lý thông báo trước khi tiếp tục.

```powershell
git add src/benchmark_pipeline.py docs/huong_dan_checkpoint4.md .gitignore
git diff --cached --stat
git commit -m "checkpoint-4: add reproducible benchmark runner"
git tag cp4-baseline-v1
git rev-parse HEAD
```

Đọc bảng staged trước commit để bảo đảm chỉ có file dự định. Tag phải mới; nếu đã có tag này, không xóa/ghi đè, dùng tên v2 và ghi đúng tên vào báo cáo. Chỉ chạy đo khi commit thành công, hoặc Git báo không có thay đổi vì file đã được commit.

## 4. Chạy baseline: 1 warm-up + 3 lần đo

```powershell
$snapshot = ".\data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z"
Test-Path "$snapshot\manifest.json"
```

Kết quả phải là True. Sau đó:

```powershell
python .\src\benchmark_pipeline.py `
  --snapshot "$snapshot" `
  --label baseline `
  --runs 3 `
  --warmup-runs 1 `
  --shuffle-partitions 200 `
  --cache-note "Cung may, cam sac, dong ung dung nang; 1 warm-up moi cau hinh; khong xoa OS cache"
```

Sửa cache-note nếu điều kiện thực tế khác. Không dùng `--demo` cho dữ liệu 25M.

Script chạy lần lượt, không chạy 4 Spark cùng lúc. Mỗi lần tạo JVM mới; warm-up không tính vào median. Không gọi DataFrame cache. OS cache có thể còn ấm; warm-up không chứng minh mọi input đều nằm trong RAM. Các đợt đo cần cùng chính sách này. Tại CP3 khoảng 3–4 phút/lần, có thể dự trù khoảng 15–25 phút cho cả đợt, thời gian thực tế tùy máy.

Output cuối phải có `BATCH SUCCESS median=...` và `EVIDENCE=...`. Mỗi run có log riêng; terminal chỉ hiện tiến độ. Nếu thấy `FAILED`/traceback, không lấy số đo đó làm baseline; xem `console.log` của run đang lỗi.

**Các file script tạo:**

| File | Nội dung |
| --- | --- |
| `reports/benchmark.csv` | Mỗi lần đo, runtime, process wall, shuffle/spill, commit; warmup được đánh dấu |
| `reports/explain-before.txt` | Plan join và aggregation của lần baseline cuối |
| `docs/evidence/checkpoint4/baseline_<UTC>/batch.json` | Trung vị, min/max, cấu hình, chữ ký correctness, commit |
| `.../run_01/stages.csv` | Số task, task median/max, stage wall, shuffle/spill theo stage |
| `.../run_01/spark-properties.json` | Spark properties từ event log |
| `.../run_01/sql-executions.json` | SQL descriptions/plans, đối chiếu bằng sql_execution_ids trong stages.csv |
| `.../run_01/pipeline_evidence/` | Bản sao CP3 summary, quality, schema, plan, previews |
| `logs/checkpoint4/<batch>/<run>/` | Spark event log thô, giữ local |

Trước khi đo, script lưu bản sao evidence/report CP3 cũ trong thư mục batch. Pipeline gốc vẫn ghi đè output/evidence CP3 như trước; từng lần benchmark được sao lưu riêng trước lần tiếp theo. Không chạy pipeline thủ công đồng thời với script.

Nếu script báo đã có `PYSPARK_SUBMIT_ARGS`, kiểm tra bằng `$env:PYSPARK_SUBMIT_ARGS` và gửi nội dung để xử lý; không âm thầm xóa cấu hình đang dùng.

## 5. Đọc baseline và chọn bottleneck

```powershell
$baseline = Get-ChildItem .\docs\evidence\checkpoint4 -Directory -Filter "baseline_*" |
    Sort-Object Name -Descending | Select-Object -First 1
if (-not $baseline) { throw "Chua co baseline batch" }
$batch = Get-Content "$($baseline.FullName)\batch.json" -Raw -Encoding UTF8 | ConvertFrom-Json
if ($batch.status -ne "success") { throw "Baseline chua thanh cong; xem log truoc" }
$batch | Select-Object status,git_commit,runtime_median_seconds,runtime_min_seconds,runtime_max_seconds
$batch.runs | Format-Table run,warmup,runtime_seconds,shuffle_partitions
Import-Csv "$($baseline.FullName)\run_01\stages.csv" -Encoding UTF8 |
    Select-Object -First 10 stage_id,name,stage_wall_ms,successful_task_attempts,task_median_ms,task_max_ms,shuffle_read_bytes,disk_spill_bytes |
    Format-Table -AutoSize -Wrap
```

Đối chiếu 3 lần, không chỉ một run. `stages.csv` được sắp theo tổng executor runtime; tổng này là công việc của các task, không phải thời gian end-to-end hay critical path. Stage wall có thể chồng lấp. Shuffle read và write là hai góc nhìn của trao đổi dữ liệu, không cộng hai số rồi gọi là dung lượng input. Spill memory là kích thước dữ liệu trong bộ nhớ đã spill, không phải số byte RAM sử dụng; disk spill là byte ghi spill ra đĩa. Task max/median chỉ gợi ý lệch tải, chưa tự chứng minh skew do key.

Trong khi Spark chạy có thể mở http://localhost:4040, chụp Stages/SQL và stage chậm để bổ sung. Nếu port bận xem URL trong console.log. UI thường biến mất sau spark.stop; event logs đã được lưu để xem lại bằng History Server nếu cần. Nguồn: https://spark.apache.org/docs/3.5.7/monitoring.html

Những hướng xem xét, chỉ chọn sau evidence:

| Quan sát thực tế | Giả thuyết có thể thử |
| --- | --- |
| Stage shuffle tốn đáng kể, nhiều task rất nhỏ, overhead lớn so với làm việc hữu ích | Giảm riêng shuffle partitions từ 200 xuống một giá trị hợp lý |
| Một vài task rất dài và nhận nhiều dữ liệu hơn phần còn lại | Điều tra phân bố key trước khi chọn biện pháp xử lý skew |
| Lặp lại cùng bước scan/transform chiếm đáng kể tổng công việc | Cân nhắc persist tại đúng điểm, kiểm tra RAM và unpersist; đây là thí nghiệm code riêng |

AQE đang bật nên 200 là cấu hình danh nghĩa, không bảo đảm stage có đúng 200 task. Phải xem số task thực tế. Plan CP3 đã có BroadcastHashJoin; thêm broadcast hint có thể không làm thay đổi gì. Warning RowBasedKeyValueBatch không đủ để kết luận bottleneck RAM. `Exchange` chỉ cho thấy trao đổi dữ liệu, chưa cho thấy nó chiếm phần lớn runtime.

## 6. Viết hypothesis trước khi chạy after

Tạo `reports/experiment-log.md`, ghi:

```text
Experiment: E01
Baseline commit/tag và batch:
Input hashes, counts và điều kiện máy:
Observation: stage/operator nào, số đo nào, bằng chứng ở file nào?
Hypothesis: Nếu ... do ..., thì khi thay ... tôi kỳ vọng ...;
            counts/schema/KPI/digest phải giữ nguyên.
Một thay đổi: giá trị trước -> sau.
Controls: input, local[2], memory, AQE, Spark/Python/Java, code nghiệp vụ,
          min_ratings=50, phạm vi timer và warm-up giữ nguyên.
Expected signal:
After batch và commit/tag:
Results, correctness, decision, limitations:
```

Không điền bottleneck và kết quả theo dự đoán. Script hiện hỗ trợ thí nghiệm **chỉ đổi shuffle partitions**, và từ chối nếu code pipeline/resources/output khác baseline. Nếu evidence yêu cầu đổi code (persist, xử lý skew...), cần thiết kế phép đo tương ứng thay vì cố dùng runner này.

## 7. After, correctness và quyết định

Sau khi chốt một giá trị shuffle có căn cứ, chạy cùng script với `--label after`, `--reference` trỏ thư mục baseline batch và `--shuffle-partitions` bằng giá trị đang thử; vẫn 1 warm-up + 3 lần đo, cùng note điều kiện. Chưa chạy bước này khi chưa phân tích baseline. Ghi giá trị vào experiment-log và commit trước khi đo để có mốc cấu hình thí nghiệm. Source pipeline được giữ nguyên; thông số thí nghiệm nằm trong lệnh và invocation.json.

Runner kiểm trước/sau:

1. Input hash/bytes, code, tham số và resources giống nhau, ngoại trừ shuffle_partitions đã khai báo.
2. Quality counts/duplicate/null và số dòng clean giống nhau.
3. Join counts và unmatched giống nhau.
4. Aggregation counts, eligible, tổng rating_count và digest movie_stats giống nhau.
5. Schema giống nhau.

Mỗi lần after có `assertions.json`; bất kỳ FAIL nào sẽ dừng batch. Thay config có thể khiến rerun_check của pipeline CP3 ghi FIRST RUN OR BASELINE CHANGED; correctness CP4 là đối chiếu baseline độc lập ở assertions.json.

Các mốc expected của snapshot đã dùng CP3:

| Chỉ số | Giá trị |
| --- | ---: |
| Ratings input/clean/join/matched | 25,000,095 |
| Movies input/clean | 62,423 |
| Invalid, duplicate key groups, unmatched | 0 |
| movie_stats rows | 59,047 |
| Tổng rating_count | 25,000,095 |
| Phim >=50 ratings | 13,176 |

Digest tham chiếu CP3: `15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb`.

Tính giảm thời gian = (median_before - median_after) / median_before × 100%; speedup factor = median_before / median_after. Không gọi phần trăm giảm thời gian là speedup factor. Báo cả 3 runtime và min–max. Nếu chênh nhỏ so với dao động hoặc hai đợt bị khác tải máy, kết luận chưa đủ bằng chứng, đo xác nhận trước khi KEEP. Có thể chạy baseline xác nhận sau after để phát hiện lệch theo thời gian, ghi lại toàn bộ các batch.

KEEP khi correctness PASS và hiệu quả có căn cứ; REVERT khi sai kết quả hoặc chậm hơn. Không cần ép ra kết quả nhanh hơn; báo trung thực thí nghiệm chưa cải thiện và lý do. Tag phiên bản thí nghiệm, nếu revert thì giữ lịch sử/bằng chứng của lần thử.

## 8. Báo cáo, slides và GitHub

Tạo `reports/checkpoint4.md` gồm: baseline, bottleneck evidence, hypothesis/change, before/after, correctness, decision/limitations. Không để số liệu ví dụ trong bản nộp.

| Slide template | Nội dung từ dự án |
| --- | --- |
| 1. Tổng quan | Nhóm, đề tài, baseline/experiment commit, median và quyết định |
| 2. Baseline | Pipeline CP3, full25M, input bytes, local[2], env/config, 3 runtime + median |
| 3. Bottleneck | Ảnh/CSV stage thực tế và claim có số liệu |
| 4. Hypothesis | Một thay đổi, cơ chế kỳ vọng, biến giữ cố định |
| 5. Before/After | Median runtime, task/stage, shuffle/spill; đơn vị rõ ràng |
| 6. Correctness & decision | Assertions PASS/FAIL, KEEP/REVERT, hạn chế đo local và next action |

Pitch tối đa 4 phút theo brief. Đề xuất chia khoảng 20s / 40s / 50s / 40s / 50s / 40s.

Trước khi nộp, repo cần:

- Code benchmark, pipeline và hướng dẫn tái lập.
- `reports/benchmark.csv`, `reports/experiment-log.md`.
- `reports/explain-before.txt`, `reports/explain-after.txt`.
- `reports/checkpoint4.md`, slide đã điền số thật.
- Evidence trước/sau và commit/tag baseline + experiment.

Chỉ git add các đường dẫn cụ thể, kiểm tra staged trước commit. Không git add toàn bộ data/output/logs. Commit các CSV/JSON/plan nhỏ; console.log có thể bị `.gitignore` loại, nếu cần nộp thì chọn file đại diện thay vì force-add cả logs. Lưu raw event logs local; có thể nộp liên kết riêng nếu giảng viên yêu cầu. Chưa có quyền đẩy GitHub từ môi trường trợ lý, các lệnh push thực hiện trên máy đã đăng nhập của bạn.

## Phạm vi kiểm tra của công cụ bổ sung

Runner cần Python >=3.11 như pipeline hiện tại. Kiểm tra tích hợp dùng dữ liệu tổng hợp nhỏ trên Linux/PySpark3.5.7; đây chỉ xác minh thao tác chạy/sao lưu/metrics/correctness, không phải kết quả benchmark Windows hay full25M. Kết quả nộp bài phải được tạo bằng các lệnh FULL trên máy thật.
