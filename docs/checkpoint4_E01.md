# Chạy thí nghiệm E01 sau baseline đã thành công

Baseline của bạn: `baseline_20261119T034316325631Z`, commit `214d333640f75b02a981f4b15e4c86500929db30`, median 635.156s.

## 1. Áp dụng gói E01

Trước khi chép file, ở thư mục repo chạy `git status`. Nếu có sửa source chưa lưu, commit hoặc sao lưu chúng trước; không ghi đè những thay đổi đó. Baseline đã đo và thư mục evidence giữ nguyên.

Gói E01 có hai source cập nhật cùng tài liệu/kết quả phân tích. Giải nén vào repo để:

- Cập nhật `src/pipeline.py`: chỉ đổi biểu thức user_count và dòng mô tả tương ứng.
- Cập nhật `src/benchmark_pipeline.py`: hỗ trợ đối chiếu thay đổi code E01 với source baseline.
- Thêm `reports/experiment-E01.md`, `reports/cp4_baseline_stage_summary.csv`, `docs/checkpoint4_E01.md`.

Kiểm tra diff:

```powershell
git diff -- src/pipeline.py
```

Chỉ có hai dòng thay đổi: `countDistinct(userId)` thành `count(*)` tại tính user_count, và mô tả metric của báo cáo. Các checks uniqueness và chất lượng phải còn nguyên. Không đổi shuffle/memory/cores trong thí nghiệm này.

```powershell
git add src/pipeline.py src/benchmark_pipeline.py docs/checkpoint4_E01.md reports/experiment-E01.md reports/cp4_baseline_stage_summary.csv
git diff --cached --stat
git commit -m "checkpoint-4 E01: avoid redundant distinct after uniqueness validation"
git tag cp4-e01-candidate-v1
git rev-parse HEAD
```

Nếu commit/tag lỗi, dừng xử lý trước. Không ghi đè tag đã có; dùng tên mới. Đây là candidate, chưa phải kết luận tối ưu thành công.

## 2. Chạy after với cùng điều kiện baseline

Trong PowerShell đã activate movielens và cấu hình Hadoop như khi baseline chạy thành công:

```powershell
$snapshot = ".\data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z"
$baseline = ".\docs\evidence\checkpoint4\baseline_20261119T034316325631Z"
Test-Path "$snapshot\manifest.json"
Test-Path "$baseline\batch.json"
```

Cả hai True rồi chạy:

```powershell
python .\src\benchmark_pipeline.py `
  --snapshot "$snapshot" `
  --label after `
  --experiment unique-user-count `
  --reference "$baseline" `
  --runs 3 `
  --warmup-runs 1 `
  --shuffle-partitions 200 `
  --cache-note "Cung may, cam sac, dong ung dung nang; 1 warm-up moi cau hinh; khong xoa OS cache"
```

Giữ thực tế nguồn điện/power mode/tác vụ nền/OneDrive như baseline, không chỉ giữ nguyên câu cache-note. Không chạy hai Spark đồng thời. Không dùng --demo khi nộp full25M. Dự trù thời gian đủ cho bốn lượt full; tốc độ sau tối ưu chưa biết trước.

**Runner cũ không có cờ `--experiment` và sẽ từ chối thay đổi source. Phải cập nhật cả hai file trước khi chạy.** Không cần đo lại baseline chỉ vì thêm phép đối chiếu E01; logic timer và thu metrics không đổi. Nếu các tài nguyên thực tế đã đổi thì phải thiết kế lại phép đo công bằng.

Runner kiểm tra source đã đảo về đúng hash baseline trước khi bắt đầu. Nếu báo thêm chỉnh sửa hoặc line endings khác, dừng và gửi thông báo để xử lý; không bỏ qua check. Nếu source nguyên vẹn nhưng đã lưu CRLF thay LF, cần khôi phục đúng source bytes rồi áp dụng lại, không sửa hash baseline.

Lượt warm-up có thể ghi `[RERUN] FIRST RUN OR BASELINE CHANGED` vì hash code đã đổi. Đó là thông báo rerun của CP3; correctness CP4 nằm trong `assertions.json` và phải PASS độc lập. Nếu một assertion FAIL, script dừng; không sửa số liệu để vượt check.

## 3. Lấy kết quả after

Khi có `BATCH SUCCESS`, lấy đúng tên batch từ dòng EVIDENCE. Hoặc tìm batch mới nhất:

```powershell
$after = Get-ChildItem .\docs\evidence\checkpoint4 -Directory -Filter "after_*" |
    Sort-Object Name -Descending | Select-Object -First 1
if (-not $after) { throw "Chua co batch after" }
$result = Get-Content "$($after.FullName)\batch.json" -Raw -Encoding UTF8 | ConvertFrom-Json
if ($result.status -ne "success") { throw "Batch after chua thanh cong; xem log" }
$result | Select-Object status,git_commit,runtime_median_seconds,runtime_min_seconds,runtime_max_seconds,runtime_reduction_pct,speedup_factor

Compress-Archive -LiteralPath $after.FullName -DestinationPath .\reports\cp4_after_evidence.zip -Force
explorer.exe (Resolve-Path .\reports).Path
```

Gửi `cp4_after_evidence.zip` để đối chiếu runtime, shuffle/spill, final plan và assertions. After stage IDs/SQL IDs có thể đổi; phải map theo operation ghi movie_stats. Giữ bộ baseline đã gửi để so.

## 4. Phần hoàn thiện sau khi có kết quả

1. Điền after commit/batch/3 runtime/median và correctness vào `reports/experiment-E01.md`.
2. Ghi KEEP/REVERT và giới hạn kết luận; đo xác nhận nếu dao động làm kết quả chưa rõ.
3. Tổng hợp E01 vào `reports/experiment-log.md` (nếu đã có log, bổ sung vào đó, không ghi đè lịch sử).
4. Viết `reports/checkpoint4.md`; runner đã tạo `reports/benchmark.csv`, explain-before/after.
5. Điền template 6 slide theo số liệu thật và chuẩn bị pitch tối đa4 phút.
6. Commit source/report/evidence nhỏ, lưu tags và push GitHub. Không add raw/Parquet/event logs lớn.

Các kiểm tra ở môi trường trợ lý chỉ dùng dữ liệu tổng hợp nhỏ trên Linux/PySpark3.5.7; chúng xác minh correctness/công cụ, không thay cho FULL after trên máy Windows.
