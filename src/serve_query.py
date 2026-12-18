"""Checkpoint 5: Serving Layer CLI (Spark SQL trên bảng Gold Parquet).

Phục vụ 3 truy vấn nghiệp vụ thực tế của hệ thống gợi ý phim MovieLens 25M:
- Q1 (Primary): Top K phim điểm cao nhất trong một năm (mặc định 2019, >= 500 ratings)
                từ gold/yearly_movie_kpi — dùng cho biên tập nội dung & cold-start fallback theo năm.
- Q2 (Secondary): Top K phim điểm cao nhất toàn hệ thống (>= 50 ratings)
                từ gold/movie_kpi — dùng cho global popularity fallback.
- Q3 (Analytics): Xu hướng lượng đánh giá và điểm trung bình qua các năm (1995–2019)
                từ gold/yearly_summary.

Hỗ trợ --verify-against-silver để đối chiếu từng dòng theo khóa giữa kết quả Serving (Gold)
và truy vấn tương đương chạy trực tiếp trên tầng Silver (ratings_enriched).

Ví dụ demo nhanh (5–10 giây):
    python src/serve_query.py --year 2019 --min-year-ratings 500 --top-k 10
Ví dụ kèm kiểm chứng và lưu evidence:
    python src/serve_query.py --verify-against-silver --save-evidence
"""

import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from quality_report import save_plan, write_json


DEFAULT_SNAPSHOT_NAME = "run_20261021T112109411641Z"


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--snapshot-name",
        default=DEFAULT_SNAPSHOT_NAME,
        help="Tên thư mục snapshot trong output/checkpoint5/",
    )
    parser.add_argument("--year", type=int, default=2019, help="Năm lọc cho truy vấn Q1")
    parser.add_argument(
        "--min-year-ratings",
        type=int,
        default=500,
        help="Ngưỡng lượt đánh giá tối thiểu trong năm cho Q1",
    )
    parser.add_argument(
        "--min-overall-ratings",
        type=int,
        default=50,
        help="Ngưỡng lượt đánh giá tối thiểu toàn thời gian cho Q2",
    )
    parser.add_argument("--top-k", type=int, default=10, help="Số lượng phim trả về")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument(
        "--verify-against-silver",
        action="store_true",
        help="Đối chiếu kết quả Serving trên Gold với truy vấn tương đương trên Silver",
    )
    parser.add_argument(
        "--save-evidence",
        action="store_true",
        help="Lưu kết quả JSON/CSV và execution plan vào docs/evidence/checkpoint5/",
    )
    parser.add_argument(
        "--project-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
    )
    return parser.parse_args()


def write_rows_csv(path: Path, columns, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[col] for col in columns])


def rows_equal_by_key(gold_rows, silver_rows, key_fields, compare_fields):
    """So sánh kết quả Serving với Silver theo khóa, cho phép dung sai 1e-12 cho số thực."""
    if len(gold_rows) != len(silver_rows):
        return False, f"Row count mismatch: gold={len(gold_rows)} vs silver={len(silver_rows)}"
    g_map = {tuple(r[k] for k in key_fields): r for r in gold_rows}
    s_map = {tuple(r[k] for k in key_fields): r for r in silver_rows}
    if set(g_map.keys()) != set(s_map.keys()):
        return False, "Key sets differ between Gold serving and Silver"
    for key in g_map:
        gr, sr = g_map[key], s_map[key]
        for col in compare_fields:
            gv, sv = gr[col], sr[col]
            if isinstance(gv, float) or isinstance(sv, float):
                if abs(float(gv) - float(sv)) > 1e-12:
                    return False, f"Float mismatch at key={key} col={col}: {gv} vs {sv}"
            elif gv != sv:
                return False, f"Value mismatch at key={key} col={col}: {gv} vs {sv}"
    return True, "EXACT_MATCH"


def main():
    args = parse_args()
    project = args.project_root.resolve()
    base = project / "output" / "checkpoint5" / args.snapshot_name
    gold_root = base / "gold"
    silver_root = base / "silver"
    evidence_root = project / "docs" / "evidence" / "checkpoint5" / args.snapshot_name

    if not (gold_root / "yearly_movie_kpi").exists():
        raise SystemExit(
            f"Chưa có tầng Gold tại {gold_root}. Chạy src/storage_pipeline.py trước."
        )

    spark = (
        SparkSession.builder.master(args.master)
        .appName("MovieLensCheckpoint5Serving")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    executed_at = datetime.now(timezone.utc).isoformat()

    try:
        gold_yearly_movie = spark.read.parquet(str(gold_root / "yearly_movie_kpi"))
        gold_movie = spark.read.parquet(str(gold_root / "movie_kpi"))
        gold_yearly_summary = spark.read.parquet(str(gold_root / "yearly_summary"))

        gold_yearly_movie.createOrReplaceTempView("yearly_movie_kpi")
        gold_movie.createOrReplaceTempView("movie_kpi")
        gold_yearly_summary.createOrReplaceTempView("yearly_summary")

        # Q1: Top K movies in target year with min ratings threshold
        sql_q1 = (
            f"SELECT movieId, title, genres, rating_count, rating_sum, "
            f"ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating, user_count "
            f"FROM yearly_movie_kpi "
            f"WHERE rating_year = {args.year} AND rating_count >= {args.min_year_ratings} "
            f"ORDER BY avg_rating DESC, rating_count DESC, movieId ASC "
            f"LIMIT {args.top_k}"
        )
        t0 = perf_counter()
        df_q1 = spark.sql(sql_q1)
        q1_rows = [r.asDict() for r in df_q1.collect()]
        q1_elapsed = round(perf_counter() - t0, 4)

        # Q2: Top K movies overall with min ratings threshold
        sql_q2 = (
            f"SELECT movieId, title, genres, rating_count, rating_sum, "
            f"ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating, user_count, "
            f"first_rating_year, last_rating_year "
            f"FROM movie_kpi "
            f"WHERE rating_count >= {args.min_overall_ratings} "
            f"ORDER BY avg_rating DESC, rating_count DESC, movieId ASC "
            f"LIMIT {args.top_k}"
        )
        t0 = perf_counter()
        df_q2 = spark.sql(sql_q2)
        q2_rows = [r.asDict() for r in df_q2.collect()]
        q2_elapsed = round(perf_counter() - t0, 4)

        # Q3: Yearly rating volume and average rating trend
        sql_q3 = (
            "SELECT rating_year, total_ratings, distinct_movies, rating_sum, "
            "ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating "
            "FROM yearly_summary "
            "ORDER BY rating_year ASC"
        )
        t0 = perf_counter()
        df_q3 = spark.sql(sql_q3)
        q3_rows = [r.asDict() for r in df_q3.collect()]
        q3_elapsed = round(perf_counter() - t0, 4)

        verification = None
        if args.verify_against_silver:
            silver_enriched = spark.read.parquet(str(silver_root / "ratings_enriched"))
            matched = silver_enriched.filter(F.col("has_metadata"))

            # Verify Q1 against Silver directly
            silver_q1_df = (
                matched.filter(F.col("rating_year") == args.year)
                .groupBy("movieId", "title", "genres")
                .agg(
                    F.count("*").alias("rating_count"),
                    F.sum("rating").alias("rating_sum"),
                    F.avg("rating").alias("avg_rating"),
                    F.count("*").alias("user_count"),
                )
                .withColumn("avg_rating_rounded", F.round("avg_rating", 4))
                .filter(F.col("rating_count") >= args.min_year_ratings)
                .orderBy(F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId"))
                .limit(args.top_k)
            )
            silver_q1_rows = [r.asDict() for r in silver_q1_df.collect()]
            q1_ok, q1_msg = rows_equal_by_key(
                q1_rows,
                silver_q1_rows,
                ["movieId"],
                ["title", "genres", "rating_count", "rating_sum", "avg_rating", "user_count"],
            )
            assert q1_ok, f"Q1 verification vs Silver FAILED: {q1_msg}"

            # Verify Q2 against Silver directly
            silver_q2_df = (
                matched.groupBy("movieId", "title", "genres")
                .agg(
                    F.count("*").alias("rating_count"),
                    F.sum("rating").alias("rating_sum"),
                    F.avg("rating").alias("avg_rating"),
                    F.count("*").alias("user_count"),
                    F.min("rating_year").alias("first_rating_year"),
                    F.max("rating_year").alias("last_rating_year"),
                )
                .withColumn("avg_rating_rounded", F.round("avg_rating", 4))
                .filter(F.col("rating_count") >= args.min_overall_ratings)
                .orderBy(F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId"))
                .limit(args.top_k)
            )
            silver_q2_rows = [r.asDict() for r in silver_q2_df.collect()]
            q2_ok, q2_msg = rows_equal_by_key(
                q2_rows,
                silver_q2_rows,
                ["movieId"],
                [
                    "title",
                    "genres",
                    "rating_count",
                    "rating_sum",
                    "avg_rating",
                    "user_count",
                    "first_rating_year",
                    "last_rating_year",
                ],
            )
            assert q2_ok, f"Q2 verification vs Silver FAILED: {q2_msg}"

            # Verify Q3 against Silver directly
            silver_q3_df = (
                matched.groupBy("rating_year")
                .agg(
                    F.count("*").alias("total_ratings"),
                    F.countDistinct("movieId").alias("distinct_movies"),
                    F.sum("rating").alias("rating_sum"),
                    F.avg("rating").alias("avg_rating"),
                )
                .withColumn("avg_rating_rounded", F.round("avg_rating", 4))
                .orderBy("rating_year")
            )
            silver_q3_rows = [r.asDict() for r in silver_q3_df.collect()]
            q3_ok, q3_msg = rows_equal_by_key(
                q3_rows,
                silver_q3_rows,
                ["rating_year"],
                ["total_ratings", "distinct_movies", "rating_sum", "avg_rating"],
            )
            assert q3_ok, f"Q3 verification vs Silver FAILED: {q3_msg}"

            verification = {
                "verified_at_utc": datetime.now(timezone.utc).isoformat(),
                "q1_gold_vs_silver": {"pass": q1_ok, "detail": q1_msg, "rows": len(q1_rows)},
                "q2_gold_vs_silver": {"pass": q2_ok, "detail": q2_msg, "rows": len(q2_rows)},
                "q3_gold_vs_silver": {"pass": q3_ok, "detail": q3_msg, "rows": len(q3_rows)},
                "all_pass": q1_ok and q2_ok and q3_ok,
            }

        payload_q1 = {
            "query_id": "Q1_top_movies_by_year",
            "user_persona": "Biên tập nội dung & dịch vụ gợi ý cold-start theo năm",
            "business_question": (
                f"Top {args.top_k} phim được đánh giá cao nhất năm {args.year} "
                f"(tối thiểu {args.min_year_ratings} lượt đánh giá)"
            ),
            "source_table": "gold/yearly_movie_kpi",
            "snapshot_name": args.snapshot_name,
            "executed_at_utc": executed_at,
            "filters": {
                "rating_year": args.year,
                "min_year_ratings": args.min_year_ratings,
                "top_k": args.top_k,
            },
            "units": {
                "rating_count": "lượt đánh giá",
                "rating_sum": "tổng điểm (bội số 0.5)",
                "avg_rating": "điểm trung bình (thang 0.5–5.0)",
                "user_count": "người dùng duy nhất",
            },
            "sql": sql_q1,
            "elapsed_seconds": q1_elapsed,
            "verified_against_silver": bool(verification and verification["q1_gold_vs_silver"]["pass"]),
            "row_count": len(q1_rows),
            "rows": q1_rows,
        }

        payload_q2 = {
            "query_id": "Q2_top_movies_overall",
            "user_persona": "Dịch vụ gợi ý phim (global popularity fallback cho user mới)",
            "business_question": (
                f"Top {args.top_k} phim có điểm trung bình cao nhất toàn hệ thống "
                f"(tối thiểu {args.min_overall_ratings} lượt đánh giá)"
            ),
            "source_table": "gold/movie_kpi",
            "snapshot_name": args.snapshot_name,
            "executed_at_utc": executed_at,
            "filters": {
                "min_overall_ratings": args.min_overall_ratings,
                "top_k": args.top_k,
            },
            "units": {
                "rating_count": "lượt đánh giá",
                "rating_sum": "tổng điểm (bội số 0.5)",
                "avg_rating": "điểm trung bình (thang 0.5–5.0)",
                "user_count": "người dùng duy nhất",
                "first_rating_year": "năm UTC",
                "last_rating_year": "năm UTC",
            },
            "sql": sql_q2,
            "elapsed_seconds": q2_elapsed,
            "verified_against_silver": bool(verification and verification["q2_gold_vs_silver"]["pass"]),
            "row_count": len(q2_rows),
            "rows": q2_rows,
        }

        payload_q3 = {
            "query_id": "Q3_yearly_rating_trend",
            "user_persona": "Product Analyst / Quản trị hệ thống gợi ý",
            "business_question": "Xu hướng tổng lượt đánh giá, số phim hoạt động và điểm trung bình theo từng năm (1995–2019)",
            "source_table": "gold/yearly_summary",
            "snapshot_name": args.snapshot_name,
            "executed_at_utc": executed_at,
            "filters": {},
            "units": {
                "rating_year": "năm UTC",
                "total_ratings": "lượt đánh giá",
                "distinct_movies": "phim được đánh giá",
                "rating_sum": "tổng điểm",
                "avg_rating": "điểm trung bình (thang 0.5–5.0)",
            },
            "sql": sql_q3,
            "elapsed_seconds": q3_elapsed,
            "verified_against_silver": bool(verification and verification["q3_gold_vs_silver"]["pass"]),
            "row_count": len(q3_rows),
            "rows": q3_rows,
        }

        print(f"\n=== Q1: {payload_q1['business_question']} (Gold SQL, {q1_elapsed:.4f}s) ===")
        df_q1.select(
            "movieId", "title", "genres", "rating_count", "avg_rating_rounded", "user_count"
        ).show(args.top_k, truncate=45)

        print(f"\n=== Q2: {payload_q2['business_question']} (Gold SQL, {q2_elapsed:.4f}s) ===")
        df_q2.select(
            "movieId", "title", "rating_count", "avg_rating_rounded", "first_rating_year", "last_rating_year"
        ).show(args.top_k, truncate=45)

        print(f"\n=== Q3: {payload_q3['business_question']} (Gold SQL, {q3_elapsed:.4f}s) ===")
        df_q3.select(
            "rating_year", "total_ratings", "distinct_movies", "avg_rating_rounded"
        ).show(30, truncate=False)

        if verification is not None:
            print("=== SERVING VERIFICATION VS SILVER ===")
            print(json.dumps(verification, indent=2, ensure_ascii=False))

        if args.save_evidence:
            evidence_root.mkdir(parents=True, exist_ok=True)
            write_json(evidence_root / f"serving_q1_top_movies_{args.year}.json", payload_q1)
            write_rows_csv(
                evidence_root / f"serving_q1_top_movies_{args.year}.csv",
                ["movieId", "title", "genres", "rating_count", "rating_sum", "avg_rating_rounded", "user_count"],
                q1_rows,
            )
            write_json(evidence_root / "serving_q2_top_movies_overall.json", payload_q2)
            write_rows_csv(
                evidence_root / "serving_q2_top_movies_overall.csv",
                ["movieId", "title", "genres", "rating_count", "rating_sum", "avg_rating_rounded", "user_count", "first_rating_year", "last_rating_year"],
                q2_rows,
            )
            write_json(evidence_root / "serving_q3_yearly_trend.json", payload_q3)
            write_rows_csv(
                evidence_root / "serving_q3_yearly_trend.csv",
                ["rating_year", "total_ratings", "distinct_movies", "rating_sum", "avg_rating_rounded"],
                q3_rows,
            )
            save_plan(df_q1, evidence_root / "plan_serving_q1_gold.txt")
            save_plan(df_q2, evidence_root / "plan_serving_q2_gold.txt")
            save_plan(df_q3, evidence_root / "plan_serving_q3_gold.txt")
            if verification is not None:
                write_json(evidence_root / "serving_verification.json", verification)
            print(f"[SAVED] Serving evidence -> {evidence_root}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
