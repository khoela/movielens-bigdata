"""Checkpoint 5: Fair Storage Benchmark (CSV vs Flat Parquet vs Partitioned Parquet + Gold Serving).

So sánh công bằng trên CHÍNH XÁC CÙNG tập dữ liệu logic Silver (ratings_enriched, 25,000,095 dòng):
1. csv_flat           : CSV không nén (compression=none, header=true, escape='"'), repartition(8) -> 8 files.
2. parquet_flat       : Parquet Snappy phẳng (unpartitioned), repartition(8) -> 8 files.
3. parquet_partitioned: Parquet Snappy phân vùng theo rating_year (1 file/năm -> 25 files).
(Kèm mục đối chiếu riêng: gold_serving đọc trực tiếp bảng materialized gold/yearly_movie_kpi.)

Protocol tuân thủ Brief Buổi 12:
- Cùng snapshot, cùng schema, cùng truy vấn nghiệp vụ Q1 (lọc rating_year=2019, >=500 ratings, Top 10),
  cùng Spark config (local[2], UTC, AQE=true, shuffle=200), cùng máy.
- 1 lần warm-up mỗi phương án (không tính vào số đo) + xuất explain("formatted") + assert kết quả khớp.
- 3 vòng đo luân phiên thứ tự (rotated rounds), clearCache() trước mỗi lượt, assert khớp từng lượt.
- Báo cáo từng lần đo, median, bytes, file count, avg file size, storage saving %, speedup factor,
  và ghi rõ giới hạn OS cache / local mode / kết hợp format + codec.

Chạy từ thư mục gốc repo:
    python src/benchmark_storage.py
"""

import argparse
import csv
import json
import platform
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from quality_report import save_plan, write_json


DEFAULT_SNAPSHOT_NAME = "run_20261021T112109411641Z"

ENRICHED_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType()),
        StructField("userId", IntegerType()),
        StructField("rating", DoubleType()),
        StructField("timestamp", LongType()),
        StructField("rating_ts_utc", TimestampType()),
        StructField("title", StringType()),
        StructField("genres", StringType()),
        StructField("has_metadata", BooleanType()),
        StructField("rating_year", IntegerType()),
    ]
)
ENRICHED_COLUMNS = ENRICHED_SCHEMA.fieldNames()


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-name", default=DEFAULT_SNAPSHOT_NAME)
    parser.add_argument("--year", type=int, default=2019)
    parser.add_argument("--min-year-ratings", type=int, default=500)
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--flat-partitions", type=int, default=8)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument(
        "--skip-prepare",
        action="store_true",
        help="Dùng lại thư mục benchmark CSV/Parquet flat nếu đã chuẩn bị trước đó",
    )
    parser.add_argument(
        "--project-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
    )
    args = parser.parse_args()
    if args.rounds < 3:
        parser.error("--rounds phải >= 3 theo benchmark protocol")
    return args


def disk_stats(path: Path):
    files = [
        item
        for item in path.rglob("part-*")
        if item.is_file() and not item.name.endswith(".crc")
    ]
    sizes = [item.stat().st_size for item in files]
    total = sum(sizes)
    n = len(sizes)
    return {
        "bytes": total,
        "mb": round(total / (1024 * 1024), 4),
        "files": n,
        "avg_file_bytes": round(total / n, 2) if n else 0,
        "min_file_bytes": min(sizes) if sizes else 0,
        "max_file_bytes": max(sizes) if sizes else 0,
    }


def silver_query(df, year, min_ratings, top_k):
    """Truy vấn Q1 trên tầng Silver: Top K phim năm `year` có >= `min_ratings` lượt đánh giá."""
    return (
        df.filter((F.col("rating_year") == F.lit(year)) & F.col("has_metadata"))
        .groupBy("movieId", "title", "genres")
        .agg(
            F.count("*").alias("rating_count"),
            F.sum("rating").alias("rating_sum"),
            F.avg("rating").alias("avg_rating"),
            F.count("*").alias("user_count"),
        )
        .filter(F.col("rating_count") >= F.lit(min_ratings))
        .orderBy(F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId"))
        .limit(top_k)
    )


def gold_query(df, year, min_ratings, top_k):
    """Cùng truy vấn Q1 đọc từ bảng Gold materialized (yearly_movie_kpi)."""
    return (
        df.filter(
            (F.col("rating_year") == F.lit(year))
            & (F.col("rating_count") >= F.lit(min_ratings))
        )
        .select(
            "movieId",
            "title",
            "genres",
            "rating_count",
            "rating_sum",
            "avg_rating",
            "user_count",
        )
        .orderBy(F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId"))
        .limit(top_k)
    )


def assert_results_equal(actual_rows, expected_rows, label):
    assert len(actual_rows) == len(expected_rows), (
        f"{label}: row count {len(actual_rows)} != {len(expected_rows)}"
    )
    for idx, (a, e) in enumerate(zip(actual_rows, expected_rows)):
        ad, ed = a.asDict(), e.asDict()
        for key in ("movieId", "title", "genres", "rating_count", "user_count"):
            assert ad[key] == ed[key], f"{label} row {idx} col {key}: {ad[key]} != {ed[key]}"
        for key in ("rating_sum", "avg_rating"):
            assert abs(float(ad[key]) - float(ed[key])) <= 1e-12, (
                f"{label} row {idx} col {key}: {ad[key]} != {ed[key]}"
            )


def main():
    args = parse_args()
    project = args.project_root.resolve()
    base = project / "output" / "checkpoint5" / args.snapshot_name
    silver_partitioned_path = base / "silver" / "ratings_enriched"
    gold_yearly_movie_path = base / "gold" / "yearly_movie_kpi"
    bench_root = base / "benchmark"
    csv_flat_path = bench_root / "csv_flat"
    parquet_flat_path = bench_root / "parquet_flat"
    evidence_root = project / "docs" / "evidence" / "checkpoint5" / args.snapshot_name
    reports_root = project / "reports"
    evidence_root.mkdir(parents=True, exist_ok=True)
    reports_root.mkdir(parents=True, exist_ok=True)

    if not silver_partitioned_path.exists() or not gold_yearly_movie_path.exists():
        raise SystemExit(
            f"Chưa có dữ liệu Silver/Gold tại {base}. Chạy src/storage_pipeline.py trước."
        )

    spark = (
        SparkSession.builder.master(args.master)
        .appName("MovieLensCheckpoint5Benchmark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. PREPARE: materialize identical Silver logical dataset into CSV flat and Parquet flat
        prepare_times = {}
        if not args.skip_prepare or not csv_flat_path.exists() or not parquet_flat_path.exists():
            print("[PREPARE] Ghi cùng Silver dataset (25,000,095 dòng) sang csv_flat và parquet_flat...", flush=True)
            silver_src = (
                spark.read.parquet(str(silver_partitioned_path))
                .select(*ENRICHED_COLUMNS)
                .repartition(args.flat_partitions)
            )
            t0 = perf_counter()
            (
                silver_src.write.mode("overwrite")
                .option("header", True)
                .option("compression", "none")
                .option("quote", '"')
                .option("escape", '"')
                .csv(str(csv_flat_path))
            )
            prepare_times["write_csv_flat_s"] = round(perf_counter() - t0, 3)
            print(f"[PREPARE] csv_flat done in {prepare_times['write_csv_flat_s']}s", flush=True)

            t0 = perf_counter()
            (
                silver_src.write.mode("overwrite")
                .option("compression", "snappy")
                .parquet(str(parquet_flat_path))
            )
            prepare_times["write_parquet_flat_s"] = round(perf_counter() - t0, 3)
            print(f"[PREPARE] parquet_flat done in {prepare_times['write_parquet_flat_s']}s", flush=True)

        silver_paths = {
            "csv_flat": csv_flat_path,
            "parquet_flat": parquet_flat_path,
            "parquet_partitioned": silver_partitioned_path,
        }
        codecs = {
            "csv_flat": "none (uncompressed CSV, RFC-4180 quote/escape)",
            "parquet_flat": "snappy (flat, 8 files)",
            "parquet_partitioned": "snappy (partitionBy rating_year, 1 file/year)",
            "gold_yearly_movie_kpi": "snappy (pre-aggregated Gold mart)",
        }

        def read_silver(kind):
            if kind == "csv_flat":
                return (
                    spark.read.schema(ENRICHED_SCHEMA)
                    .option("header", True)
                    .option("quote", '"')
                    .option("escape", '"')
                    .csv(str(silver_paths[kind]))
                )
            return spark.read.parquet(str(silver_paths[kind])).select(*ENRICHED_COLUMNS)

        # Verify total row count of csv_flat and parquet_flat equals parquet_partitioned
        expected_silver_rows = read_silver("parquet_partitioned").count()
        csv_rows = read_silver("csv_flat").count()
        pq_flat_rows = read_silver("parquet_flat").count()
        assert csv_rows == expected_silver_rows == pq_flat_rows, (
            f"Row count mismatch across benchmark layouts: csv={csv_rows}, "
            f"parquet_flat={pq_flat_rows}, parquet_partitioned={expected_silver_rows}"
        )
        print(f"[VERIFY LAYOUTS] All 3 Silver layouts have identical row count: {expected_silver_rows:,}", flush=True)

        # Expected query output from materialized Gold
        expected = gold_query(
            spark.read.parquet(str(gold_yearly_movie_path)),
            args.year,
            args.min_year_ratings,
            args.top_k,
        ).collect()
        assert len(expected) == args.top_k

        # 2. WARM-UP + EXECUTION PLANS (excluded from measured runs)
        kinds = list(silver_paths.keys())
        warmup_records = []
        for kind in kinds:
            spark.catalog.clearCache()
            q_df = silver_query(read_silver(kind), args.year, args.min_year_ratings, args.top_k)
            save_plan(q_df, evidence_root / f"plan_{kind}.txt")
            t0 = perf_counter()
            res = q_df.collect()
            sec = round(perf_counter() - t0, 6)
            assert_results_equal(res, expected, f"warmup:{kind}")
            st = disk_stats(silver_paths[kind])
            warmup_records.append(
                {
                    "scope": "silver_storage_benchmark",
                    "format": kind,
                    "round": 0,
                    "warmup": True,
                    "seconds": sec,
                    "bytes": st["bytes"],
                    "files": st["files"],
                    "avg_file_bytes": st["avg_file_bytes"],
                    "codec": codecs[kind],
                }
            )
            print(f"[WARMUP] {kind:<22} {sec:>8.4f}s | {st['mb']:>8.2f} MB | {st['files']} files", flush=True)

        # Warm-up Gold serving separately
        spark.catalog.clearCache()
        gold_q_df = gold_query(
            spark.read.parquet(str(gold_yearly_movie_path)),
            args.year,
            args.min_year_ratings,
            args.top_k,
        )
        save_plan(gold_q_df, evidence_root / "plan_gold_serving_bench.txt")
        t0 = perf_counter()
        gold_res = gold_q_df.collect()
        gold_warm_s = round(perf_counter() - t0, 6)
        assert_results_equal(gold_res, expected, "warmup:gold_yearly_movie_kpi")
        gold_st = disk_stats(gold_yearly_movie_path)
        warmup_records.append(
            {
                "scope": "gold_serving_reference",
                "format": "gold_yearly_movie_kpi",
                "round": 0,
                "warmup": True,
                "seconds": gold_warm_s,
                "bytes": gold_st["bytes"],
                "files": gold_st["files"],
                "avg_file_bytes": gold_st["avg_file_bytes"],
                "codec": codecs["gold_yearly_movie_kpi"],
            }
        )
        print(f"[WARMUP] {'gold_yearly_movie_kpi':<22} {gold_warm_s:>8.4f}s | {gold_st['mb']:>8.2f} MB | {gold_st['files']} files", flush=True)

        # 3. MEASURED ROUNDS (interleaved / rotated order)
        measured_records = []
        for round_idx in range(args.rounds):
            rotated = kinds[round_idx % len(kinds) :] + kinds[: round_idx % len(kinds)]
            for kind in rotated:
                spark.catalog.clearCache()
                t0 = perf_counter()
                res = silver_query(
                    read_silver(kind), args.year, args.min_year_ratings, args.top_k
                ).collect()
                sec = round(perf_counter() - t0, 6)
                assert_results_equal(res, expected, f"round{round_idx+1}:{kind}")
                st = disk_stats(silver_paths[kind])
                measured_records.append(
                    {
                        "scope": "silver_storage_benchmark",
                        "format": kind,
                        "round": round_idx + 1,
                        "warmup": False,
                        "seconds": sec,
                        "bytes": st["bytes"],
                        "files": st["files"],
                        "avg_file_bytes": st["avg_file_bytes"],
                        "codec": codecs[kind],
                    }
                )
                print(
                    f"[ROUND {round_idx+1}] {kind:<22} {sec:>8.4f}s",
                    flush=True,
                )

            # Gold serving reference measurement in the same round
            spark.catalog.clearCache()
            t0 = perf_counter()
            gold_res = gold_query(
                spark.read.parquet(str(gold_yearly_movie_path)),
                args.year,
                args.min_year_ratings,
                args.top_k,
            ).collect()
            gold_sec = round(perf_counter() - t0, 6)
            assert_results_equal(gold_res, expected, f"round{round_idx+1}:gold_yearly_movie_kpi")
            measured_records.append(
                {
                    "scope": "gold_serving_reference",
                    "format": "gold_yearly_movie_kpi",
                    "round": round_idx + 1,
                    "warmup": False,
                    "seconds": gold_sec,
                    "bytes": gold_st["bytes"],
                    "files": gold_st["files"],
                    "avg_file_bytes": gold_st["avg_file_bytes"],
                    "codec": codecs["gold_yearly_movie_kpi"],
                }
            )
            print(f"[ROUND {round_idx+1}] {'gold_yearly_movie_kpi':<22} {gold_sec:>8.4f}s", flush=True)

        all_records = warmup_records + measured_records

        # Save CSV logs (both in evidence and reports/)
        fieldnames = list(all_records[0].keys())
        for csv_out in (
            evidence_root / "benchmark_storage.csv",
            reports_root / "benchmark_storage.csv",
        ):
            with csv_out.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(all_records)

        # Build summary metrics
        summary_variants = {}
        csv_stats = disk_stats(csv_flat_path)
        csv_runs = [
            r["seconds"]
            for r in measured_records
            if r["format"] == "csv_flat"
        ]
        csv_median = median(csv_runs)

        for fmt, path, scope_name in (
            ("csv_flat", csv_flat_path, "silver_storage_benchmark"),
            ("parquet_flat", parquet_flat_path, "silver_storage_benchmark"),
            ("parquet_partitioned", silver_partitioned_path, "silver_storage_benchmark"),
            ("gold_yearly_movie_kpi", gold_yearly_movie_path, "gold_serving_reference"),
        ):
            runs = [r["seconds"] for r in measured_records if r["format"] == fmt]
            warm = [r["seconds"] for r in warmup_records if r["format"] == fmt][0]
            st = disk_stats(path)
            med = median(runs)
            summary_variants[fmt] = {
                "scope": scope_name,
                "codec": codecs[fmt],
                **st,
                "warmup_s": round(warm, 6),
                "runs_s": runs,
                "median_s": round(med, 6),
                "min_s": round(min(runs), 6),
                "max_s": round(max(runs), 6),
                "storage_saving_pct_vs_csv": round(
                    (csv_stats["bytes"] - st["bytes"]) / csv_stats["bytes"] * 100.0, 2
                ),
                "speedup_vs_csv": round(csv_median / med, 2),
            }

        # Parquet flat vs Parquet partitioned direct comparison
        pq_flat_med = summary_variants["parquet_flat"]["median_s"]
        pq_part_med = summary_variants["parquet_partitioned"]["median_s"]
        gold_med = summary_variants["gold_yearly_movie_kpi"]["median_s"]

        summary = {
            "measured_at_utc": datetime.now(timezone.utc).isoformat(),
            "snapshot_name": args.snapshot_name,
            "silver_logical_rows": expected_silver_rows,
            "query": {
                "id": "Q1_top_movies_by_year",
                "rating_year": args.year,
                "min_year_ratings": args.min_year_ratings,
                "top_k": args.top_k,
                "action": "collect()",
                "all_runs_verified_equal_to_gold": True,
            },
            "prepare_times": prepare_times,
            "variants": summary_variants,
            "comparisons": {
                "parquet_flat_storage_saving_pct_vs_csv": summary_variants["parquet_flat"][
                    "storage_saving_pct_vs_csv"
                ],
                "parquet_partitioned_storage_saving_pct_vs_csv": summary_variants[
                    "parquet_partitioned"
                ]["storage_saving_pct_vs_csv"],
                "parquet_flat_speedup_vs_csv": summary_variants["parquet_flat"][
                    "speedup_vs_csv"
                ],
                "parquet_partitioned_speedup_vs_csv": summary_variants[
                    "parquet_partitioned"
                ]["speedup_vs_csv"],
                "parquet_partitioned_speedup_vs_parquet_flat": round(
                    pq_flat_med / pq_part_med, 2
                ),
                "gold_serving_speedup_vs_csv": summary_variants["gold_yearly_movie_kpi"][
                    "speedup_vs_csv"
                ],
                "gold_serving_speedup_vs_parquet_partitioned": round(
                    pq_part_med / gold_med, 2
                ),
            },
            "environment": {
                "spark": spark.version,
                "python": platform.python_version(),
                "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                "platform": platform.platform(),
                "master": spark.sparkContext.master,
                "timezone": spark.conf.get("spark.sql.session.timeZone"),
                "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
                "driver_memory": spark.sparkContext.getConf().get(
                    "spark.driver.memory", "1g (default)"
                ),
                "flat_upstream_partitions": args.flat_partitions,
                "rounds": args.rounds,
                "warmup_runs_per_variant": 1,
                "cache_policy": "spark.catalog.clearCache() before every run; no DataFrame cached; OS page cache not dropped",
                "limitations": (
                    "Chạy Spark local[2] trên 1 máy Windows; không đại diện cluster phân tán. "
                    "OS page cache không bị xóa giữa các lượt (đã luân phiên thứ tự chạy để giảm thiên lệch). "
                    "CSV không nén (none) so với Parquet Snappy phản ánh cấu hình thực tế, "
                    "không cô lập riêng ảnh hưởng của định dạng cột và thuật toán nén. "
                    "Partitioned Parquet khác thêm bố cục thư mục và số file (25 file vs 8 file)."
                ),
            },
        }
        write_json(evidence_root / "benchmark_summary.json", summary)
        print("\n=== BENCHMARK SUMMARY ===")
        print(json.dumps(summary["variants"], indent=2, ensure_ascii=False))
        print("\n=== COMPARISONS ===")
        print(json.dumps(summary["comparisons"], indent=2, ensure_ascii=False))
        print(f"[SAVED] {evidence_root / 'benchmark_summary.json'} & reports/benchmark_storage.csv")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
