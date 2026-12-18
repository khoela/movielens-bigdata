# CP6 Deterministic Test Fixture (`data/fixtures/cp6_fixture`)

Bộ dữ liệu tổng hợp nhỏ (được phép commit Git) dùng cho bộ test tích hợp **T01–T06** (`src/run_tests_cp6.py`) và chạy thử end-to-end nhanh (`python src/run_e2e.py --config config/fixture_config.json`) mà không cần tải file 681 MB.

## Nội dung & Expected tính tay độc lập

- **`ml-25m/movies.csv` (5 dòng):** 4 phim hợp lệ (`101, 102, 103, 104`) + 1 dòng lỗi (`movieId=-5`, `title=""` → rejected).
- **`ml-25m/ratings.csv` (11 dòng):**
  - 6 lượt đánh giá hợp lệ khớp metadata:
    - Năm 2018: `(u1, m101, 4.0)`, `(u2, m101, 5.0)` → tổng `9.0`
    - Năm 2019: `(u1, m102, 3.5)`, `(u2, m102, 4.5)`, `(u3, m102, 4.0)`, `(u3, m103, 5.0)` → tổng `17.0`
  - 1 lượt hợp lệ nhưng `movieId=999` không có metadata → `unmatched_ratings` (`has_metadata=False`).
  - 1 dòng trùng hoàn toàn `(u1, m101, 4.0)` → loại bởi `dropDuplicates` (`exact_duplicates_removed=1`).
  - 3 dòng lỗi quality → `rejected_ratings`: `rating=6.0` (`invalid_rating`), `userId=-1` (`invalid_userId`), `rating=abc` (`parse_error;invalid_rating`).
- **Expected kiểm chứng:**
  - Silver: `7` ratings clean (`6` matched, `1` unmatched), `4` movies clean.
  - Gold `movie_kpi`: `3` phim (`101, 102, 103`), tổng `rating_count = 6`, tổng `rating_sum = 26.0`.
  - Serving Q1 (`year=2019`, `min_year_ratings=2`): trả về duy nhất `movieId=102` (`Beta Classic, The (2019)`, `rating_count=3`, `avg_rating=4.0`).
