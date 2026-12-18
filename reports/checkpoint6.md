# Checkpoint 6 — Tích hợp hệ thống, Kiểm thử & Nghiệm thu thử (Nhóm 5)

**Nhóm:** Nhóm 5 (Lê Văn Đăng Khoa, Nguyễn Cửu Quốc Bảo, Nguyễn Đình Thi, Nguyễn Đình Hữu Phúc)
**Đề tài:** Hệ thống gợi ý phim cá nhân hóa ở quy mô lớn (MovieLens 25M)
**Repo:** https://github.com/khoela/movielens-bigdata
**Base Commit CP5:** `9086526` (`tag: cp5-storage-serving-v1`) · **Ngày hoàn thành CP6:** 18/12/2026
**Trạng thái nghiệm thu thử:** **CONDITIONAL** *(0 lỗi P0; E2E 25M & 6/6 test T01–T06 PASS; còn 1 hạng mục P1 mở rộng ALS cho Buổi 15)*.

---

## 1. Kiến trúc triển khai thực tế

- **Luồng tích hợp một lệnh (`src/run_e2e.py`):**
  `GroupLens ml-25m.zip (Source)` → `src/ingest_movielens.py (Bronze CSV + manifest SHA-256)` → `Stage 1: ingest_verify (fail-fast)` → `Stage 2: Spark process_and_store (Silver Parquet partitionBy rating_year + Gold 3 bảng KPI + Quality Gate)` → `Stage 3: serve (Spark SQL Q1/Q2/Q3 + verify vs Silver)` → `Stage 4: Structured Monitoring JSONL`.
- **Quyết định Batch vs Streaming:**
  - Chọn **Batch Pipeline** vì MovieLens 25M là kho dữ liệu lịch sử tĩnh (25.000.095 ratings, 1995–2019), phù hợp xử lý định kỳ, tái lập tuyệt đối và cung cấp tập sạch huấn luyện mô hình ALS. Không dùng Kafka/streaming để tránh tăng độ phức tạp không cần thiết cho bài toán batch.
  - **Giới hạn đã nhận diện:** Chạy trên Spark `local[2]` (1 máy Windows, 8 GB RAM), không có cập nhật thời gian thực, `mode("overwrite")` cục bộ chưa nguyên tử (ACID) giữa nhiều thư mục nếu crash giữa lúc ghi.

---

## 2. Kết quả chạy End-to-End thực tế (FULL MovieLens 25M)

- **Lệnh chạy 1 lệnh:**
  ```powershell
  python src\run_e2e.py --config config\pipeline_config.json
  ```
- **Run ID:** `e2e_20261218T160343Z_da612c` · **Status:** `SUCCESS` (`exit_code = 0`) · **Tổng thời gian:** `377.031 s`
  - Stage 1 (`ingest_verify`): `0.595 s` — xác minh SHA-256 & `681,299,086 bytes` của snapshot `run_20261021T112109411641Z`.
  - Stage 2 (`process_and_store`): `372.038 s` — ghi Silver (`25,000,095` ratings sạch / 25 phân vùng năm; `62,423` movies sạch / 1 file; `0` rejected; `0` unmatched) và 3 bảng Gold (`movie_kpi`: `59,047`; `yearly_movie_kpi`: `323,737`; `yearly_summary`: `25`; `total_rating_sum = 88,346,697.0`; khớp nguyên SHA-256 CP3/CP4 `15947f79...bb2bb`).
  - Stage 3 (`serve`): `4.360 s` (riêng Spark SQL Q1 trên Gold: **`0.5136 s`**) — Top 10 phim năm 2019 (≥ 500 lượt): `#1` *Shawshank Redemption, The (1994)* (`3,617` lượt, `4.3730`), `#2` *12 Angry Men (1957)* (`805` lượt, `4.3634`), `#3` *Spirited Away* (`1,934` lượt, `4.3159`), xác minh `EXACT_MATCH` trực tiếp với Silver.
- **Evidence thật:** `docs/evidence/checkpoint6/full_run/e2e_run_summary.json`, `docs/evidence/checkpoint6/full_run/serving_q1.json`, `docs/evidence/checkpoint6/monitoring_log.jsonl`.
- **Lệnh demo nhanh bằng fixture (~15 giây, không cần file 681 MB):**
  ```powershell
  python src\run_e2e.py --config config\fixture_config.json
  ```

---

## 3. Kết quả kiểm thử tích hợp T01–T06 (`reports/test-results.csv`)

Toàn bộ 6 bài test bắt buộc được chạy tự động bằng **`python src/run_tests_cp6.py`** gọi trực tiếp `src/run_e2e.py` (PySpark thật) trên bộ fixture tính tay biết trước `data/fixtures/cp6_fixture/` trong thư mục sandbox cô lập `output/checkpoint6/test_sandbox/` (không chạm dữ liệu 25M):

| ID | Nội dung kiểm thử | Expected | Actual | Status | Evidence | Phụ trách |
| :---: | --- | --- | --- | :---: | --- | --- |
| **T01** | Happy path (Fixture E2E) | `exit=0`; Silver `(7r,4m)`; Gold 3 phim; `sum=26.0`; Q1=`movieId=102 (3, 4.0)` | `exit=0; silver=(7r,4m); gold_movies=3; sum=26.0; Q1=[(102, 3, 4.0)]` | **PASS** | `docs/evidence/checkpoint6/tests/t01_t02_t03_run1_log.txt` | Khoa |
| **T02** | Data quality (Null, trùng, sai miền/kiểu) | `ratings_rej=3`; `exact_dup=1`; `movies_rej=1`; `unmatched=1` | `ratings_rej=3 (invalid_rating, invalid_userId, parse_error); exact_dup=1; movies_rej=1; unmatched=1` | **PASS** | `docs/evidence/checkpoint6/tests/t01_t02_t03_run1_log.txt` | Phúc |
| **T03** | Reconciliation theo grain | `raw=clean+rej+dup`; `sum(Silver)=sum(3 Gold)=26.0`; cross-Gold 0 lệch; Serving `EXACT_MATCH` | `raw_r(11)=7+3+1; raw_m(5)=4+1+0; sum=26.0; cross_gold=True; EXACT_MATCH` *(FULL 25M: `88,346,697.0`)* | **PASS** | `docs/evidence/checkpoint6/tests/t01_t02_t03_run1_log.txt` | Bảo |
| **T04** | Rerun / Idempotency | `exit=0`; `6/6` SHA-256 logic khớp tuyệt đối; 0 nhân đôi | `exit=0; 6/6_digests_equal=True; quality_equal=True; serving_equal=True` *(FULL 25M CP5: `7/7` SHA-256 PASS)* | **PASS** | `docs/evidence/checkpoint6/tests/t04_rerun_log.txt` | Khoa |
| **T05** | Fault injection (sandbox) | Thiếu snapshot → `exit!=0`; log lỗi rõ; output cũ nguyên vẹn 100% | `exit=1; clear_error=True; prior_output_unchanged=True (11 files)` | **PASS** | `docs/evidence/checkpoint6/tests/t05_fault_missing_input_log.txt` | Thi |
| **T06** | Recovery | Khôi phục snapshot chuẩn & chạy lại → `exit=0`; khớp 100% T01 | `exit=0; digests_equal_T01=True; serving_equal_T01=True` | **PASS** | `docs/evidence/checkpoint6/tests/t06_recovery_log.txt` | Thi |

---

## 4. Benchmark & Monitoring (`reports/benchmark-cp6.csv`)

### 4.1. Tổng hợp 2 bộ benchmark đo thật trên FULL MovieLens 25M (≥ 3 lần hợp lệ + 1 warm-up)

| Hạng mục benchmark | Baseline (3 runs → Median) | Optimized (3 runs → Median) | Speedup / Tiết kiệm | Correctness |
| --- | --- | --- | --- | :---: |
| **CP4 — Spark Pipeline E01** (`25M` E2E) | `511.85 / 635.16 / 652.74 s` → **635.156 s** | `190.83 / 191.33 / 191.79 s` → **191.333 s** | **3.32×** (−69.88%, KEEP E01) | **PASS** (`15947f79...bb2bb`) |
| **CP5 — Storage Q1** (`25M` Silver) | CSV `44.87 / 37.34 / 34.49 s` → **37.344 s** (`2,592.9 MB`) | PQ Partitioned `2.82 / 2.97 / 2.99 s` → **2.974 s** (`440.9 MB`) | **12.56×** (−82.99% đĩa, KEEP) | **PASS** (`EXACT_MATCH`) |
| **CP5 — Gold Serving** (`yearly_movie_kpi`) | *Đối chiếu phục vụ trực tiếp (`9.93 MB`, 0 shuffle)* | `0.25 / 0.12 / 0.18 s` → **0.177 s** | **210.61×** vs CSV | **PASS** (`EXACT_MATCH`) |

### 4.2. Structured Monitoring Log (`docs/evidence/checkpoint6/monitoring_log.jsonl`)
Mỗi lần chạy `src/run_e2e.py` tự động ghi 1 bản ghi JSON chuẩn (không chứa secret/PII):
- `run_id`, `timestamp_utc`, `git_commit`, `mode`, `config_file`, `snapshot_id`, `freshness_utc`
- `input_ratings`, `accepted_ratings`, `rejected_ratings`, `duplicates_removed`, `unmatched_ratings`
- `gold_movie_kpi_rows`, `gold_rating_sum`, `serving_q1_rows`, `serving_q1_elapsed_s`, `total_runtime_s`, `status`, `error`.

---

## 5. Nghiệm thu thử (Readiness), Issue Log & Kế hoạch Buổi 15 (P7)

- **Trạng thái nghiệm thu thử:** **`CONDITIONAL`** (Hệ thống Batch E2E 25M chạy ổn định, 6/6 test T01–T06 PASS, **0 lỗi P0**, đủ tài liệu bàn giao & fixture chạy ngay; còn 1 việc **P1** mở rộng mô hình ALS cá nhân hóa và 2 việc **P2** hoàn thiện trước bảo vệ cuối kỳ P7).
- **Issue Log chi tiết:** Xem [`reports/issue-log.md`](issue-log.md):
  - **I01 (P1 — Bảo & Thi, hạn 24/12/2026):** Huấn luyện/đánh giá ALS trên `silver/ratings_clean` (RMSE, Recall@10) và tích hợp Top-10 cá nhân hóa kèm fallback từ `gold/movie_kpi`; xác nhận bằng test T07.
  - **I02 (P2 — Khoa, hạn 24/12/2026):** Bổ sung cơ chế ghi vào thư mục staging tạm rồi swap sau khi Quality Gate PASS để hạn chế partial write khi crash giữa chừng; retest T05–T06.
  - **I03 (P2 — Phúc, hạn 24/12/2026):** Chạy kiểm tra chéo toàn bộ `run_tests_cp6.py` + `serve_query.py` trên máy thành viên thứ 2 và quay video demo dự phòng cho Buổi 15 (tách biệt rõ với demo live).
- **Kịch bản Demo cuối kỳ (Buổi 15):**
  - *Live:* (1) Chạy `python src/serve_query.py --year 2019 --min-year-ratings 500 --top-k 10` trên FULL 25M (~17s); (2) Chạy `python src/run_e2e.py --config config/fixture_config.json` minh họa toàn luồng 1 lệnh (~15s); (3) Mở `monitoring_log.jsonl`, `test-results.csv`, `benchmark-cp6.csv`.
  - *Dự phòng:* Video quay sẵn màn hình + toàn bộ thư mục bằng chứng JSON/CSV đã commit (luôn phân biệt rõ với kết quả chạy live).

---

## 6. Exit Ticket (Buổi 14)

- **Một kết quả đã chứng minh:** Đã tích hợp hoàn chỉnh pipeline 1 lệnh `src/run_e2e.py` chạy thành công trên FULL MovieLens 25M (`run_id=e2e_20261218T160343Z_da612c`, `377.031s`, `status=SUCCESS`) và chứng minh **6/6 test T01–T06 PASS** bằng PySpark thật (`reports/test-results.csv`), kể cả fault injection bảo toàn 11/11 file output cũ và phục hồi khớp 100%.
- **Một rủi ro còn lại:** Chưa tích hợp xong mô hình ALS cá nhân hóa (I01 — P1) và `overwrite` cục bộ chưa có tính nguyên tử ACID khi crash giữa bước ghi Parquet (I02 — P2).
- **Việc tiếp theo / người / hạn:** Bảo & Thi hoàn thiện ALS + Top-10 fallback (T07), Khoa bổ sung staging-swap (retest T05–T06), Phúc chạy kiểm tra chéo máy thứ 2 + quay backup — hoàn thành trước **24/12/2026** để chốt tag `p7-final-v1`.
