# Hướng dẫn tái lập & Demo Checkpoint 5 (Storage & Serving)

Tài liệu này hướng dẫn cách chạy lại toàn bộ pipeline Storage & Serving của Đồ án 5 trên dữ liệu thật **MovieLens 25M**, cũng như kịch bản demo trực tiếp 2 phút trên lớp.

## 1. Điều kiện tiên quyết

- Đã hoàn thành môi trường Conda `movielens` (Python 3.11.17, OpenJDK 17.0.18, PySpark 3.5.7) và `C:\hadoop\bin\{winutils.exe, hadoop.dll}` từ Checkpoint 2–4.
- Đã có raw snapshot bất biến (Bronze):
  `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z/` (có `manifest.json`, `ml-25m/ratings.csv`, `ml-25m/movies.csv`).
- Code Checkpoint 4 (`src/pipeline.py`, `src/benchmark_pipeline.py`) được giữ nguyên (frozen).

Kích hoạt môi trường trong PowerShell tại thư mục gốc repo:

```powershell
Set-Location "C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata"
conda activate movielens
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
python --version
java -version
```

## 2. Chạy Storage Pipeline (Bronze → Silver → Gold) & kiểm tra Rerun

```powershell
$snapshot = "data\raw\movielens25m\ingest_date=2026-10-21\run_20261021T112109411641Z"

# Lượt 1: tạo Silver (partitionBy rating_year) và 3 bảng Gold + quality gate
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50

# Lượt 2: chạy lại đúng cùng snapshot để kiểm chứng RERUN PASS (không nhân đôi)
python src\storage_pipeline.py --snapshot "$snapshot" --min-ratings 50
```

Kết quả mong đợi:
- Lượt 1 kết thúc với `[GOLD & QUALITY GATE] PASS` và `[SUCCESS]`.
- Lượt 2 kết thúc với `[RERUN] PASS` và ghi `docs/evidence/checkpoint5/run_20261021T112109411641Z/rerun_comparison.json` xác nhận 7/7 SHA-256 logic và số dòng của cả Silver lẫn Gold khớp tuyệt đối.

## 3. Chạy Serving Layer & kiểm chứng khớp Silver

### Demo nhanh trên lớp (chạy trong ~5–10 giây, chỉ đọc Gold)
```powershell
python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10
```
Có thể thay đổi tham số trực tiếp khi giảng viên hỏi (ví dụ năm 2016, Top 5):
```powershell
python src\serve_query.py --year 2016 --min-year-ratings 500 --top-k 5
```

### Chạy kèm đối chiếu trực tiếp với Silver & lưu evidence
```powershell
python src\serve_query.py --year 2019 --min-year-ratings 500 --min-overall-ratings 50 --top-k 10 --verify-against-silver --save-evidence
```
Kết quả mong đợi: `serving_verification.json` báo `"all_pass": true` (`EXACT_MATCH` cho Q1, Q2, Q3).

## 4. Chạy Storage Benchmark (CSV vs Parquet Flat vs Parquet Partitioned)

```powershell
python src\benchmark_storage.py --year 2019 --min-year-ratings 500 --top-k 10 --rounds 3 --flat-partitions 8
```

- Lần đầu sẽ ghi cùng 25.000.095 dòng Silver sang `output/checkpoint5/<snapshot>/benchmark/csv_flat` (8 file CSV không nén) và `parquet_flat` (8 file Parquet Snappy), sau đó chạy 1 warm-up + 3 vòng đo luân phiên cùng truy vấn Q1, lưu kết quả vào `reports/benchmark_storage.csv` và `docs/evidence/checkpoint5/<snapshot>/benchmark_summary.json` cùng các file `plan_*.txt`.
- Nếu đã có sẵn thư mục `benchmark/csv_flat` và `parquet_flat`, có thể thêm `--skip-prepare` để chỉ chạy lại vòng đo nhanh hơn.

## 5. Kịch bản Demo trực tiếp 2 phút trên lớp

1. **Chạy truy vấn Serving trực tiếp (30 giây):**
   ```powershell
   python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10
   ```
   Chỉ rõ kết quả Top 10 phim năm 2019 trả về dưới 1 giây từ `gold/yearly_movie_kpi`.
2. **Mở bằng chứng layout & execution plan (45 giây):**
   - `docs/evidence/checkpoint5/run_20261021T112109411641Z/tree_layout.txt` (chỉ 25 file cho Silver, 1 file cho `movies_clean`, ngoại lệ `rating_year=1995`).
   - `plan_parquet_partitioned.txt` vs `plan_csv_flat.txt` (chỉ rõ `PartitionFilters`, `ReadSchema`, `Batched: true` vs `Batched: false`).
3. **Mở bằng chứng Benchmark, Quality & Rerun (45 giây):**
   - `reports/benchmark_storage.csv` & `benchmark_summary.json` (CSV 2,592.92 MB / 37.344s vs Partitioned Parquet 440.93 MB / 2.974s vs Gold 0.177s).
   - `rerun_comparison.json` & `serving_verification.json` (`PASS` / `EXACT_MATCH`).
