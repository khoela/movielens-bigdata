# Hướng dẫn tái lập, kiểm thử T01–T06 & Peer Review (Checkpoint 6)

Tài liệu dành cho thành viên tiếp nhận hoặc nhóm phản biện (Peer Review) muốn chạy lại hệ thống từ đầu.

## 1. Môi trường tối thiểu (Prerequisites)
- OS: Windows 10/11 (PowerShell)
- Python 3.11 (`conda` env `movielens`), OpenJDK 17, PySpark 3.5.7 (`requirements.txt`)
- Hadoop Windows native binaries: `C:\hadoop\bin\winutils.exe` và `C:\hadoop\bin\hadoop.dll`
- File biến môi trường mẫu (không chứa secret): `.env.example`

```powershell
cd "C:\Users\LOQ\OneDrive\Máy tính\BIGDATA\movielens-bigdata"
conda activate movielens
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:HADOOP_HOME\bin;$env:Path"
```

## 2. Chạy nhanh không cần tải 681 MB (dùng Fixture chuẩn có sẵn trong Git)

### Bước A: Chạy trọn luồng 1 lệnh trên Fixture (~15 giây)
```powershell
python src\run_e2e.py --config config\fixture_config.json
```
- Exit code `0`, sinh Silver/Gold tại `output/checkpoint6/fixture_run/`, summary tại `docs/evidence/checkpoint6/fixture_run/e2e_run_summary.json` và ghi log vào `docs/evidence/checkpoint6/fixture_monitoring_log.jsonl`.

### Bước B: Chạy tự động toàn bộ bộ test T01–T06 trong sandbox (~60–90 giây)
```powershell
python src\run_tests_cp6.py
```
- Chạy độc lập trong `output/checkpoint6/test_sandbox/` (không đụng dữ liệu thật).
- Tự động sinh `reports/test-results.csv` và log từng test `docs/evidence/checkpoint6/tests/t0*_log.txt`.
- Kết quả mong đợi: `6/6 PASS` và exit code `0`.

## 3. Chạy trên dữ liệu FULL MovieLens 25M (25.000.095 ratings)

Đảm bảo đã có raw snapshot `data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z/` (hoặc tải `ml-25m.zip` đặt vào `incoming/` rồi chạy `python src/ingest_movielens.py`):

```powershell
# 1 lệnh chạy trọn luồng FULL 25M (~5–6 phút)
python src\run_e2e.py --config config\pipeline_config.json

# Demo nhanh truy vấn Serving trên Gold đã build (~17 giây)
python src\serve_query.py --year 2019 --min-year-ratings 500 --top-k 10
```

## 4. Danh mục file kiểm tra chéo (Peer Review)
- Cấu hình mẫu & không secrets: `.env.example`, `config/pipeline_config.json`, `config/fixture_config.json`
- Kết quả test T01–T06: `reports/test-results.csv` + `docs/evidence/checkpoint6/tests/`
- Benchmark đầy đủ: `reports/benchmark-cp6.csv`, `reports/benchmark.csv`, `reports/benchmark_storage.csv`
- Structured monitoring log: `docs/evidence/checkpoint6/monitoring_log.jsonl`
- Issue log & trạng thái nghiệm thu: `reports/issue-log.md`, `reports/checkpoint6.md`
- Slide báo cáo 6 trang: `reports/BigData_DoAn6_Checkpoint6_Report_Nhom5.pptx`
