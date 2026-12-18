"""Checkpoint 5: MovieLens 25M Medallion Storage Pipeline (Bronze -> Silver -> Gold).

Tầng lưu trữ:
- Bronze (read-only): raw CSV snapshot + manifest.json (xác minh SHA-256 trước và sau chạy).
- Silver (Parquet Snappy):
    * silver/ratings_clean      — partitioned by rating_year (1 file/năm), grain (userId, movieId)
    * silver/movies_clean       — unpartitioned (1 file), grain movieId
    * silver/ratings_enriched   — partitioned by rating_year (1 file/năm), left join ratings × movies
    * silver/rejected_ratings, silver/rejected_movies, silver/unmatched_ratings
- Gold (Parquet Snappy):
    * gold/movie_kpi            — grain movieId (1 dòng = 1 phim có rating matched)
    * gold/yearly_movie_kpi     — grain (rating_year, movieId)
    * gold/yearly_summary       — grain rating_year

Chạy từ thư mục gốc repo:
    python src/storage_pipeline.py --snapshot "data/raw/movielens25m/ingest_date=2026-10-21/run_20261021T112109411641Z"
"""

import argparse
import csv
import hashlib
import json
import logging
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from quality_report import (
    check_quality,
    duplicate_key_count,
    save_plan,
    save_preview,
    save_schema,
    sha256_file,
    stats_digest,
    write_json,
)


RATING_COLUMNS = ["userId", "movieId", "rating", "timestamp"]
MOVIE_COLUMNS = ["movieId", "title", "genres"]
SILVER_RATINGS_COLUMNS = [
    "userId",
    "movieId",
    "rating",
    "timestamp",
    "rating_ts_utc",
    "rating_year",
]
SILVER_ENRICHED_COLUMNS = [
    "movieId",
    "userId",
    "rating",
    "timestamp",
    "rating_ts_utc",
    "title",
    "genres",
    "has_metadata",
    "rating_year",
]
CP3_CP4_EXPECTED_MOVIE_STATS_SHA256 = (
    "15947f791ac9bca662c52fbbb6f1ebc4bc2d07f16cb8889118006ce7af6bb2bb"
)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--snapshot",
        required=True,
        help="Thư mục raw snapshot run_... có manifest.json",
    )
    parser.add_argument(
        "--min-ratings",
        type=int,
        default=50,
        help="Ngưỡng lượt đánh giá cho phim đủ điều kiện xếp hạng toàn cục",
    )
    parser.add_argument("--master", default="local[2]")
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Chế độ thử nghiệm dữ liệu nhỏ (không dùng làm evidence FULL 25M)",
    )
    parser.add_argument(
        "--project-root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
    )
    args = parser.parse_args()
    if args.min_ratings < 1:
        parser.error("--min-ratings phải >= 1")
    return args


def verify_bronze_manifest(snapshot: Path):
    """Đọc và xác minh toàn vẹn Bronze snapshot theo manifest.json."""
    manifest_path = snapshot / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy manifest.json tại {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    if manifest.get("status") != "success":
        raise ValueError("Bronze manifest chưa có status=success")
    declared = {item["path"]: item for item in manifest["files"]}
    inputs = {}
    for name in ("ratings", "movies"):
        relative = f"ml-25m/{name}.csv"
        path = snapshot / relative
        expected = declared[relative]
        actual_bytes = path.stat().st_size
        actual_hash = sha256_file(path)
        if actual_bytes != expected["bytes"] or actual_hash != expected["sha256"]:
            raise ValueError(f"Bronze raw không khớp manifest: {path}")
        inputs[name] = {
            "path": str(path),
            "bytes": actual_bytes,
            "sha256": actual_hash,
        }
    cutoff = datetime.fromisoformat(
        manifest["ingested_at_utc"].replace("Z", "+00:00")
    )
    if cutoff.tzinfo is None:
        raise ValueError("ingested_at_utc trong manifest phải có múi giờ")
    return manifest, inputs, int(cutoff.timestamp())


def read_bronze_csv(spark, path, schema, multiline=False):
    return (
        spark.read.schema(schema)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("escape", '"')
        .option("multiLine", multiline)
        .csv(str(path))
    )


def dir_data_stats(path: Path):
    """Đếm data files (part-* trừ .crc) và thống kê dung lượng."""
    if not path.exists():
        return {
            "files": 0,
            "bytes": 0,
            "mb": 0.0,
            "avg_file_bytes": 0,
            "min_file_bytes": 0,
            "max_file_bytes": 0,
        }
    files = [
        item
        for item in path.rglob("part-*")
        if item.is_file() and not item.name.endswith(".crc")
    ]
    sizes = [item.stat().st_size for item in files]
    total = sum(sizes)
    count = len(sizes)
    return {
        "files": count,
        "bytes": total,
        "mb": round(total / (1024 * 1024), 4),
        "avg_file_bytes": round(total / count, 2) if count else 0,
        "min_file_bytes": min(sizes) if sizes else 0,
        "max_file_bytes": max(sizes) if sizes else 0,
    }


def partition_breakdown(path: Path):
    """Thống kê từng thư mục phân vùng (ví dụ rating_year=YYYY)."""
    rows = []
    if not path.exists():
        return rows
    for child in sorted(path.iterdir()):
        if child.is_dir() and "=" in child.name:
            st = dir_data_stats(child)
            rows.append({"partition": child.name, **st})
    return rows


def ordered_table_digest(df, order_cols):
    """SHA-256 logic của toàn bộ dòng trong bảng sau khi sắp xếp theo khóa chính."""
    digest = hashlib.sha256()
    for row in df.orderBy(*order_cols).toLocalIterator():
        rec = json.dumps(
            row.asDict(),
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
            default=str,
        )
        digest.update((rec + "\n").encode("utf-8"))
    return digest.hexdigest()


def same_dataframe(df_a, df_b, columns):
    """So sánh hai DataFrame theo nội dung logic (multiset exact match)."""
    a = df_a.select(*columns)
    b = df_b.select(*columns)
    return (
        a.exceptAll(b).limit(1).count() == 0
        and b.exceptAll(a).limit(1).count() == 0
    )


def save_csv_sample(df, path: Path, order_by, limit=20):
    path.parent.mkdir(parents=True, exist_ok=True)
    save_preview(df, path, order_by, limit=limit)


def build_tree_report(output_root: Path, table_stats: dict, year_partitions: dict):
    """Tạo báo cáo cấu trúc thư mục và kích thước file cho evidence."""
    lines = [
        f"Output root: {output_root}",
        "=" * 88,
        f"{'Layer / Table':<34} {'Files':>6} {'Total Bytes':>15} {'Size (MB)':>10} {'Avg File (MB)':>14}",
        "-" * 88,
    ]
    for name, st in table_stats.items():
        avg_mb = st["avg_file_bytes"] / (1024 * 1024) if st["files"] else 0.0
        lines.append(
            f"{name:<34} {st['files']:>6d} {st['bytes']:>15,d} {st['mb']:>10.2f} {avg_mb:>14.2f}"
        )
    lines.append("")
    for label, parts in year_partitions.items():
        lines.append(f"--- Partition breakdown: {label} ({len(parts)} partitions) ---")
        lines.append(f"{'Partition':<22} {'Files':>6} {'Bytes':>14} {'Size (MB)':>10}")
        for item in parts:
            lines.append(
                f"{item['partition']:<22} {item['files']:>6d} {item['bytes']:>14,d} {item['mb']:>10.3f}"
            )
        lines.append("")
    return "\n".join(lines)


def run_pipeline(args):
    started = time.perf_counter()
    project = args.project_root.resolve()
    snapshot = Path(args.snapshot)
    if not snapshot.is_absolute():
        snapshot = project / snapshot
    snapshot = snapshot.resolve()

    scope = (
        "DEMO — không dùng làm evidence FULL MovieLens 25M"
        if args.demo
        else "FULL MovieLens 25M"
    )
    folder = ("demo_" if args.demo else "") + snapshot.name
    output_root = project / "output" / "checkpoint5" / folder
    silver_root = output_root / "silver"
    gold_root = output_root / "gold"
    evidence_root = project / "docs" / "evidence" / "checkpoint5" / folder
    samples_root = evidence_root / "samples"
    evidence_root.mkdir(parents=True, exist_ok=True)
    samples_root.mkdir(parents=True, exist_ok=True)

    summary_path = evidence_root / "summary.json"
    first_run_path = evidence_root / "summary_first_run.json"
    previous = (
        json.loads(summary_path.read_text(encoding="utf-8"))
        if summary_path.exists()
        else None
    )

    logger = logging.getLogger("checkpoint5_storage")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    for handler in (
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            evidence_root / "storage_pipeline.log", mode="w", encoding="utf-8"
        ),
    ):
        handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
        logger.addHandler(handler)

    summary = {
        "status": "running",
        "checkpoint": "checkpoint5",
        "scope": scope,
        "snapshot": str(snapshot),
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "output_root": str(output_root),
        "evidence_root": str(evidence_root),
        "parameters": {
            "min_ratings": args.min_ratings,
            "master": args.master,
            "demo": args.demo,
            "silver_ratings_partition_key": "rating_year",
            "parquet_codec": "snappy",
        },
    }
    write_json(summary_path, summary)

    spark = None
    try:
        logger.info("[START] CP5 Storage Pipeline | scope=%s | snapshot=%s", scope, snapshot)
        manifest, bronze_inputs, cutoff = verify_bronze_manifest(snapshot)
        summary["bronze"] = {
            "source_run_id": manifest["run_id"],
            "ingested_at_utc": manifest["ingested_at_utc"],
            "source_url": manifest.get("source_url"),
            "source_sha256": manifest.get("source_sha256"),
            "inputs": bronze_inputs,
            "total_bytes": sum(v["bytes"] for v in bronze_inputs.values()),
            "policy": "immutable raw snapshot; verified SHA-256 pre-run and post-run",
        }
        summary["code_sha256"] = {
            name: sha256_file(Path(__file__).with_name(name))
            for name in ("storage_pipeline.py", "quality_report.py")
        }

        spark = (
            SparkSession.builder.master(args.master)
            .appName("MovieLensCheckpoint5Storage")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.csv.parser.columnPruning.enabled", "false")
            .config("spark.sql.parquet.compression.codec", "snappy")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        summary["environment"] = {
            "python": platform.python_version(),
            "os": platform.platform(),
            "spark": spark.version,
            "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
            "master": spark.sparkContext.master,
            "timezone": spark.conf.get("spark.sql.session.timeZone"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "auto_broadcast_threshold": spark.conf.get("spark.sql.autoBroadcastJoinThreshold"),
            "parquet_codec": spark.conf.get("spark.sql.parquet.compression.codec"),
            "driver_memory": spark.sparkContext.getConf().get(
                "spark.driver.memory", "1g (default)"
            ),
        }

        # ------------------------------------------------------------------
        # 1. BRONZE READ & QUALITY CHECK
        # ------------------------------------------------------------------
        rating_schema = StructType(
            [
                StructField("userId", IntegerType()),
                StructField("movieId", IntegerType()),
                StructField("rating", DoubleType()),
                StructField("timestamp", LongType()),
                StructField("_corrupt_record", StringType()),
            ]
        )
        movie_schema = StructType(
            [
                StructField("movieId", IntegerType()),
                StructField("title", StringType()),
                StructField("genres", StringType()),
                StructField("_corrupt_record", StringType()),
            ]
        )
        ratings_raw = read_bronze_csv(spark, bronze_inputs["ratings"]["path"], rating_schema)
        movies_raw = read_bronze_csv(
            spark, bronze_inputs["movies"]["path"], movie_schema, multiline=True
        )

        rq, valid_r, reasons_r = check_quality(
            ratings_raw,
            {
                "parse_error": F.col("_corrupt_record").isNotNull(),
                "invalid_userId": F.col("userId").isNull() | (F.col("userId") <= 0),
                "invalid_movieId": F.col("movieId").isNull() | (F.col("movieId") <= 0),
                "invalid_rating": F.col("rating").isNull()
                | ~F.col("rating").isin([i / 2 for i in range(1, 11)]),
                "invalid_timestamp": F.col("timestamp").isNull()
                | (F.col("timestamp") <= 0)
                | (F.col("timestamp") > cutoff),
            },
            RATING_COLUMNS,
        )
        mq, valid_m, reasons_m = check_quality(
            movies_raw,
            {
                "parse_error": F.col("_corrupt_record").isNotNull(),
                "invalid_movieId": F.col("movieId").isNull() | (F.col("movieId") <= 0),
                "empty_title": F.col("title").isNull()
                | (F.length(F.trim("title")) == 0),
                "empty_genres": F.col("genres").isNull()
                | (F.length(F.trim("genres")) == 0),
            },
            MOVIE_COLUMNS,
        )
        if not args.demo and (rq["input_rows"] != 25000095 or mq["input_rows"] != 62423):
            raise ValueError(
                "Input không khớp MovieLens 25M (25,000,095 ratings & 62,423 movies)."
            )
        logger.info("[BRONZE->QUALITY] ratings_in=%d invalid=%d | movies_in=%d invalid=%d",
                    rq["input_rows"], rq["invalid_rows"], mq["input_rows"], mq["invalid_rows"])

        # Quarantine rejected rows
        rejected_r_path = silver_root / "rejected_ratings"
        rejected_m_path = silver_root / "rejected_movies"
        (
            ratings_raw.filter(~valid_r)
            .withColumn("rejection_reason", reasons_r)
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(rejected_r_path))
        )
        (
            movies_raw.filter(~valid_m)
            .withColumn("rejection_reason", reasons_m)
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(rejected_m_path))
        )

        # ------------------------------------------------------------------
        # 2. SILVER LAYER (Parquet Snappy, partitioned by rating_year)
        # ------------------------------------------------------------------
        clean_r_df = (
            ratings_raw.filter(valid_r)
            .select(*RATING_COLUMNS)
            .dropDuplicates(RATING_COLUMNS)
            .withColumn("rating_ts_utc", F.from_unixtime("timestamp").cast("timestamp"))
            .withColumn("rating_year", F.year("rating_ts_utc"))
            .select(*SILVER_RATINGS_COLUMNS)
        )
        clean_m_df = (
            movies_raw.filter(valid_m)
            .select(*MOVIE_COLUMNS)
            .withColumn("title", F.trim("title"))
            .withColumn("genres", F.trim("genres"))
            .dropDuplicates(MOVIE_COLUMNS)
            .select(*MOVIE_COLUMNS)
        )

        ratings_clean_path = silver_root / "ratings_clean"
        movies_clean_path = silver_root / "movies_clean"

        # Repartition by rating_year before partitionBy to avoid small-file explosion (1 file/year)
        (
            clean_r_df.repartition(32, "rating_year")
            .write.mode("overwrite")
            .option("compression", "snappy")
            .partitionBy("rating_year")
            .parquet(str(ratings_clean_path))
        )
        # movies_clean is small (~1.5 MB): keep unpartitioned single file (avoid small files)
        (
            clean_m_df.coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(movies_clean_path))
        )

        # Read back persisted Silver and enforce strict quality assertions
        silver_ratings = spark.read.parquet(str(ratings_clean_path)).select(
            *SILVER_RATINGS_COLUMNS
        )
        silver_movies = spark.read.parquet(str(movies_clean_path)).select(*MOVIE_COLUMNS)
        n_rejected_r = spark.read.parquet(str(rejected_r_path)).count()
        n_rejected_m = spark.read.parquet(str(rejected_m_path)).count()

        rq["clean_rows"] = silver_ratings.count()
        rq["rejected_rows_persisted"] = n_rejected_r
        rq["exact_duplicates_removed"] = rq["valid_rows_before_dedup"] - rq["clean_rows"]
        rq["duplicate_key_groups"] = duplicate_key_count(
            silver_ratings, ["userId", "movieId"]
        )

        mq["clean_rows"] = silver_movies.count()
        mq["rejected_rows_persisted"] = n_rejected_m
        mq["exact_duplicates_removed"] = mq["valid_rows_before_dedup"] - mq["clean_rows"]
        mq["duplicate_key_groups"] = duplicate_key_count(silver_movies, ["movieId"])

        assert rq["input_rows"] == rq["clean_rows"] + rq["rejected_rows_persisted"] + rq["exact_duplicates_removed"], \
            "Ratings reconciliation failed: input != accepted + rejected + exact_dups"
        assert mq["input_rows"] == mq["clean_rows"] + mq["rejected_rows_persisted"] + mq["exact_duplicates_removed"], \
            "Movies reconciliation failed: input != accepted + rejected + exact_dups"
        assert rq["duplicate_key_groups"] == 0, "Silver ratings has duplicate (userId, movieId)"
        assert mq["duplicate_key_groups"] == 0, "Silver movies has duplicate movieId"
        assert rq["clean_rows"] > 0 and mq["clean_rows"] > 0

        # Verify zero nulls on all persisted Silver columns
        silver_r_nulls = (
            silver_ratings.agg(
                *[
                    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                    for c in SILVER_RATINGS_COLUMNS
                ]
            )
            .first()
            .asDict()
        )
        silver_m_nulls = (
            silver_movies.agg(
                *[
                    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                    for c in MOVIE_COLUMNS
                ]
            )
            .first()
            .asDict()
        )
        assert all(int(v or 0) == 0 for v in silver_r_nulls.values()), f"Nulls in silver_ratings: {silver_r_nulls}"
        assert all(int(v or 0) == 0 for v in silver_m_nulls.values()), f"Nulls in silver_movies: {silver_m_nulls}"
        logger.info("[SILVER CLEAN] ratings=%d (25 year partitions) | movies=%d (unpartitioned)",
                    rq["clean_rows"], mq["clean_rows"])

        # Silver Enriched: many-to-one left join ratings x movies, partitioned by rating_year
        enriched_df = (
            silver_ratings.join(
                silver_movies.withColumn("has_metadata", F.lit(True)),
                "movieId",
                "left",
            )
            .withColumn("has_metadata", F.coalesce("has_metadata", F.lit(False)))
            .select(*SILVER_ENRICHED_COLUMNS)
        )
        save_plan(enriched_df, evidence_root / "plan_silver_join.txt")

        ratings_enriched_path = silver_root / "ratings_enriched"
        (
            enriched_df.repartition(32, "rating_year")
            .write.mode("overwrite")
            .option("compression", "snappy")
            .partitionBy("rating_year")
            .parquet(str(ratings_enriched_path))
        )
        silver_enriched = spark.read.parquet(str(ratings_enriched_path)).select(
            *SILVER_ENRICHED_COLUMNS
        )

        join_agg = (
            silver_enriched.agg(
                F.count("*").alias("joined_rows"),
                F.sum(F.when(~F.col("has_metadata"), 1).otherwise(0)).alias("unmatched_rows"),
                F.sum(F.when(F.col("has_metadata"), F.col("rating")).otherwise(0.0)).alias(
                    "matched_rating_sum"
                ),
            )
            .first()
            .asDict()
        )
        join_stats = {
            "joined_rows": int(join_agg["joined_rows"]),
            "unmatched_rows": int(join_agg["unmatched_rows"] or 0),
            "matched_rows": int(join_agg["joined_rows"]) - int(join_agg["unmatched_rows"] or 0),
            "unmatched_rate_pct": 100.0
            * int(join_agg["unmatched_rows"] or 0)
            / int(join_agg["joined_rows"]),
            "matched_rating_sum": float(join_agg["matched_rating_sum"]),
        }
        assert join_stats["joined_rows"] == rq["clean_rows"], "Left join changed ratings row count!"

        unmatched_path = silver_root / "unmatched_ratings"
        (
            silver_enriched.filter(~F.col("has_metadata"))
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(unmatched_path))
        )
        logger.info("[SILVER ENRICHED] joined=%d matched=%d unmatched=%d rating_sum=%.1f",
                    join_stats["joined_rows"], join_stats["matched_rows"],
                    join_stats["unmatched_rows"], join_stats["matched_rating_sum"])

        # ------------------------------------------------------------------
        # 3. GOLD LAYER (Business KPI Marts with explicit grain & contracts)
        # ------------------------------------------------------------------
        matched_silver = silver_enriched.filter(F.col("has_metadata"))

        # Gold 1: movie_kpi — grain: 1 row = 1 rated movie (movieId)
        # Uses CP4 E01 verified rewrite: user_count = count(*) under proven (userId, movieId) uniqueness.
        movie_kpi_df = matched_silver.groupBy("movieId", "title", "genres").agg(
            F.count("*").alias("rating_count"),
            F.sum("rating").alias("rating_sum"),
            F.avg("rating").alias("avg_rating"),
            F.count("*").alias("user_count"),
            F.min("rating_year").alias("first_rating_year"),
            F.max("rating_year").alias("last_rating_year"),
        )
        save_plan(movie_kpi_df, evidence_root / "plan_gold_movie_kpi.txt")
        movie_kpi_path = gold_root / "movie_kpi"
        (
            movie_kpi_df.coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(movie_kpi_path))
        )

        # Gold 2: yearly_movie_kpi — grain: 1 row = 1 rating_year x 1 movieId
        yearly_movie_kpi_df = matched_silver.groupBy(
            "rating_year", "movieId", "title", "genres"
        ).agg(
            F.count("*").alias("rating_count"),
            F.sum("rating").alias("rating_sum"),
            F.avg("rating").alias("avg_rating"),
            F.count("*").alias("user_count"),
        )
        save_plan(yearly_movie_kpi_df, evidence_root / "plan_gold_yearly_movie_kpi.txt")
        yearly_movie_kpi_path = gold_root / "yearly_movie_kpi"
        (
            yearly_movie_kpi_df.coalesce(4)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(yearly_movie_kpi_path))
        )

        # Read back persisted Gold tables
        gold_movie_kpi = spark.read.parquet(str(movie_kpi_path))
        gold_yearly_movie_kpi = spark.read.parquet(str(yearly_movie_kpi_path))

        # Gold 3: yearly_summary — grain: 1 row = 1 rating_year
        yearly_summary_df = (
            gold_yearly_movie_kpi.groupBy("rating_year")
            .agg(
                F.sum("rating_count").alias("total_ratings"),
                F.count("*").alias("distinct_movies"),
                F.sum("rating_sum").alias("rating_sum"),
            )
            .withColumn("avg_rating", F.col("rating_sum") / F.col("total_ratings"))
            .orderBy("rating_year")
        )
        yearly_summary_path = gold_root / "yearly_summary"
        (
            yearly_summary_df.coalesce(1)
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(str(yearly_summary_path))
        )
        gold_yearly_summary = spark.read.parquet(str(yearly_summary_path))

        # ------------------------------------------------------------------
        # 4. QUALITY GATE: GRAIN, KPI RECONCILIATION, ANTI-DOUBLE-COUNT
        # ------------------------------------------------------------------
        mk_agg = (
            gold_movie_kpi.agg(
                F.count("*").alias("rows"),
                F.countDistinct("movieId").alias("distinct_keys"),
                F.sum("rating_count").alias("total_rating_count"),
                F.sum("rating_sum").alias("total_rating_sum"),
                F.sum(
                    F.when(F.col("rating_count") >= args.min_ratings, 1).otherwise(0)
                ).alias("eligible_movies"),
            )
            .first()
            .asDict()
        )
        assert int(mk_agg["rows"]) == int(mk_agg["distinct_keys"]), "movie_kpi grain violated!"
        assert int(mk_agg["total_rating_count"]) == join_stats["matched_rows"], \
            "movie_kpi total rating_count != silver matched_rows"
        assert float(mk_agg["total_rating_sum"]) == join_stats["matched_rating_sum"], \
            "movie_kpi total rating_sum != silver matched_rating_sum"

        ymk_agg = (
            gold_yearly_movie_kpi.agg(
                F.count("*").alias("rows"),
                F.sum("rating_count").alias("total_rating_count"),
                F.sum("rating_sum").alias("total_rating_sum"),
            )
            .first()
            .asDict()
        )
        ymk_distinct_keys = (
            gold_yearly_movie_kpi.select("rating_year", "movieId").distinct().count()
        )
        assert int(ymk_agg["rows"]) == ymk_distinct_keys, "yearly_movie_kpi grain violated!"
        assert int(ymk_agg["total_rating_count"]) == join_stats["matched_rows"], \
            "yearly_movie_kpi total rating_count != silver matched_rows"
        assert float(ymk_agg["total_rating_sum"]) == join_stats["matched_rating_sum"], \
            "yearly_movie_kpi total rating_sum != silver matched_rating_sum"

        # Cross-Gold reconciliation by movieId (proves zero double count!)
        rollup_from_yearly = gold_yearly_movie_kpi.groupBy("movieId").agg(
            F.sum("rating_count").alias("rating_count"),
            F.sum("rating_sum").alias("rating_sum"),
        )
        cross_gold_equal = same_dataframe(
            rollup_from_yearly,
            gold_movie_kpi.select("movieId", "rating_count", "rating_sum"),
            ["movieId", "rating_count", "rating_sum"],
        )
        assert cross_gold_equal, "Cross-Gold reconciliation (yearly_movie_kpi vs movie_kpi) FAILED!"

        # Yearly summary reconciliation directly against Silver
        ys_agg = (
            gold_yearly_summary.agg(
                F.count("*").alias("rows"),
                F.countDistinct("rating_year").alias("distinct_years"),
                F.sum("total_ratings").alias("total_ratings"),
                F.sum("rating_sum").alias("total_rating_sum"),
            )
            .first()
            .asDict()
        )
        assert int(ys_agg["rows"]) == int(ys_agg["distinct_years"]), "yearly_summary grain violated!"
        assert int(ys_agg["total_ratings"]) == join_stats["matched_rows"]
        assert float(ys_agg["total_rating_sum"]) == join_stats["matched_rating_sum"]

        silver_by_year_direct = matched_silver.groupBy("rating_year").agg(
            F.count("*").alias("total_ratings"),
            F.sum("rating").alias("rating_sum"),
        )
        yearly_summary_vs_silver_equal = same_dataframe(
            gold_yearly_summary.select("rating_year", "total_ratings", "rating_sum"),
            silver_by_year_direct,
            ["rating_year", "total_ratings", "rating_sum"],
        )
        assert yearly_summary_vs_silver_equal, "yearly_summary vs Silver reconciliation FAILED!"

        # Continuity check against Checkpoint 3 / Checkpoint 4 movie_stats SHA-256
        cp3_compat_df = gold_movie_kpi.select(
            "movieId", "title", "genres", "rating_count", "avg_rating", "user_count"
        )
        cp3_compat_sha256 = stats_digest(cp3_compat_df)
        cp3_compat_match = (
            cp3_compat_sha256 == CP3_CP4_EXPECTED_MOVIE_STATS_SHA256
            if not args.demo
            else None
        )
        if not args.demo:
            assert cp3_compat_match, (
                f"CP3/CP4 movie_stats continuity mismatch: got {cp3_compat_sha256}"
            )

        # Logical digests for rerun comparison
        silver_year_fingerprint_df = silver_ratings.groupBy("rating_year").agg(
            F.count("*").alias("rows"),
            F.sum("rating").alias("rating_sum"),
            F.sum(F.col("userId").cast("long")).alias("userId_sum"),
            F.sum(F.col("movieId").cast("long")).alias("movieId_sum"),
            F.min("timestamp").alias("min_ts"),
            F.max("timestamp").alias("max_ts"),
        )
        digests = {
            "silver_ratings_by_year_sha256": ordered_table_digest(
                silver_year_fingerprint_df, ["rating_year"]
            ),
            "silver_movies_sha256": ordered_table_digest(silver_movies, ["movieId"]),
            "gold_movie_kpi_sha256": ordered_table_digest(gold_movie_kpi, ["movieId"]),
            "gold_yearly_movie_kpi_sha256": ordered_table_digest(
                gold_yearly_movie_kpi, ["rating_year", "movieId"]
            ),
            "gold_yearly_summary_sha256": ordered_table_digest(
                gold_yearly_summary, ["rating_year"]
            ),
            "cp3_cp4_movie_stats_compat_sha256": cp3_compat_sha256,
        }

        # Verify Bronze remained 100% immutable after pipeline execution
        _, bronze_post, _ = verify_bronze_manifest(snapshot)
        bronze_immutable = bronze_post == bronze_inputs
        assert bronze_immutable, "Bronze snapshot changed during pipeline execution!"

        logger.info("[GOLD & QUALITY GATE] PASS | movie_kpi=%d | yearly_movie_kpi=%d | yearly_summary=%d",
                    int(mk_agg["rows"]), int(ymk_agg["rows"]), int(ys_agg["rows"]))

        # ------------------------------------------------------------------
        # 5. SAVE SCHEMAS, SAMPLES, LAYOUT TREE, QUALITY & RERUN EVIDENCE
        # ------------------------------------------------------------------
        schema_parts = []
        for label, df in (
            ("bronze_ratings_raw", ratings_raw),
            ("bronze_movies_raw", movies_raw),
            ("silver_ratings_clean", silver_ratings),
            ("silver_movies_clean", silver_movies),
            ("silver_ratings_enriched", silver_enriched),
            ("gold_movie_kpi", gold_movie_kpi),
            ("gold_yearly_movie_kpi", gold_yearly_movie_kpi),
            ("gold_yearly_summary", gold_yearly_summary),
        ):
            tmp = evidence_root / f"_tmp_schema_{label}.txt"
            save_schema(df, tmp)
            schema_parts.append(f"=== {label} ===\n" + tmp.read_text(encoding="utf-8"))
            tmp.unlink()
        schemas_text = "\n".join(schema_parts)
        (evidence_root / "schemas.txt").write_text(schemas_text, encoding="utf-8")
        digests["schemas_sha256"] = hashlib.sha256(
            schemas_text.replace("\r\n", "\n").encode("utf-8")
        ).hexdigest()

        # Sample rows
        save_csv_sample(
            silver_ratings,
            samples_root / "silver_ratings_clean_sample.csv",
            [F.desc("rating_year"), F.asc("userId"), F.asc("movieId")],
            limit=20,
        )
        save_csv_sample(
            silver_movies,
            samples_root / "silver_movies_clean_sample.csv",
            [F.asc("movieId")],
            limit=20,
        )
        save_csv_sample(
            gold_movie_kpi.filter(F.col("rating_count") >= args.min_ratings),
            samples_root / "gold_movie_kpi_top20.csv",
            [F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId")],
            limit=20,
        )
        save_csv_sample(
            gold_yearly_movie_kpi.filter(
                (F.col("rating_year") == 2019) & (F.col("rating_count") >= 500)
            ),
            samples_root / "gold_yearly_movie_kpi_2019_top20.csv",
            [F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId")],
            limit=20,
        )
        save_csv_sample(
            gold_yearly_summary,
            samples_root / "gold_yearly_summary.csv",
            [F.asc("rating_year")],
            limit=50,
        )

        # Storage layout stats
        table_stats = {
            "silver/ratings_clean": dir_data_stats(ratings_clean_path),
            "silver/movies_clean": dir_data_stats(movies_clean_path),
            "silver/ratings_enriched": dir_data_stats(ratings_enriched_path),
            "silver/rejected_ratings": dir_data_stats(rejected_r_path),
            "silver/rejected_movies": dir_data_stats(rejected_m_path),
            "silver/unmatched_ratings": dir_data_stats(unmatched_path),
            "gold/movie_kpi": dir_data_stats(movie_kpi_path),
            "gold/yearly_movie_kpi": dir_data_stats(yearly_movie_kpi_path),
            "gold/yearly_summary": dir_data_stats(yearly_summary_path),
        }
        year_parts = {
            "silver/ratings_clean": partition_breakdown(ratings_clean_path),
            "silver/ratings_enriched": partition_breakdown(ratings_enriched_path),
        }
        (evidence_root / "tree_layout.txt").write_text(
            build_tree_report(output_root, table_stats, year_parts), encoding="utf-8"
        )

        quality_report = {
            "bronze_immutable": bronze_immutable,
            "ratings": rq,
            "movies": mq,
            "silver_null_checks": {
                "ratings_clean": {k: int(v or 0) for k, v in silver_r_nulls.items()},
                "movies_clean": {k: int(v or 0) for k, v in silver_m_nulls.items()},
            },
            "join": join_stats,
            "gold": {
                "movie_kpi": {
                    "grain": "1 row = 1 rated movie (movieId)",
                    "rows": int(mk_agg["rows"]),
                    "distinct_keys": int(mk_agg["distinct_keys"]),
                    "unique_key_pass": int(mk_agg["rows"]) == int(mk_agg["distinct_keys"]),
                    "total_rating_count": int(mk_agg["total_rating_count"]),
                    "total_rating_sum": float(mk_agg["total_rating_sum"]),
                    "eligible_movies_min50": int(mk_agg["eligible_movies"]),
                    "reconciles_with_silver": (
                        int(mk_agg["total_rating_count"]) == join_stats["matched_rows"]
                        and float(mk_agg["total_rating_sum"]) == join_stats["matched_rating_sum"]
                    ),
                },
                "yearly_movie_kpi": {
                    "grain": "1 row = 1 rating_year x 1 movieId",
                    "rows": int(ymk_agg["rows"]),
                    "distinct_keys": int(ymk_distinct_keys),
                    "unique_key_pass": int(ymk_agg["rows"]) == int(ymk_distinct_keys),
                    "total_rating_count": int(ymk_agg["total_rating_count"]),
                    "total_rating_sum": float(ymk_agg["total_rating_sum"]),
                    "reconciles_with_silver": (
                        int(ymk_agg["total_rating_count"]) == join_stats["matched_rows"]
                        and float(ymk_agg["total_rating_sum"]) == join_stats["matched_rating_sum"]
                    ),
                    "reconciles_with_movie_kpi_by_movieId": cross_gold_equal,
                },
                "yearly_summary": {
                    "grain": "1 row = 1 rating_year",
                    "rows": int(ys_agg["rows"]),
                    "distinct_years": int(ys_agg["distinct_years"]),
                    "unique_key_pass": int(ys_agg["rows"]) == int(ys_agg["distinct_years"]),
                    "total_ratings": int(ys_agg["total_ratings"]),
                    "total_rating_sum": float(ys_agg["total_rating_sum"]),
                    "reconciles_with_silver_per_year": yearly_summary_vs_silver_equal,
                },
                "cp3_cp4_movie_stats_continuity_pass": cp3_compat_match,
            },
            "logical_digests": digests,
        }

        summary["quality"] = quality_report
        summary["storage_layout"] = {
            "tables": table_stats,
            "partition_counts": {k: len(v) for k, v in year_parts.items()},
        }
        summary["logical_digests"] = digests

        # Rerun comparison against previous successful run
        comparable = bool(
            previous
            and previous.get("status") == "success"
            and all(
                previous.get(k) == summary[k]
                for k in ("bronze", "parameters", "code_sha256", "environment")
            )
        )
        rerun_info = {"comparable_previous_success": comparable}
        if comparable:
            if not first_run_path.exists():
                write_json(first_run_path, previous)
            checks = {
                "quality_equal": previous["quality"] == summary["quality"],
                "digests_equal": previous["logical_digests"] == summary["logical_digests"],
                "row_counts_equal": (
                    previous["quality"]["ratings"]["clean_rows"] == rq["clean_rows"]
                    and previous["quality"]["movies"]["clean_rows"] == mq["clean_rows"]
                    and previous["quality"]["gold"]["movie_kpi"]["rows"] == int(mk_agg["rows"])
                    and previous["quality"]["gold"]["yearly_movie_kpi"]["rows"] == int(ymk_agg["rows"])
                    and previous["quality"]["gold"]["yearly_summary"]["rows"] == int(ys_agg["rows"])
                ),
            }
            rerun_info["checks"] = checks
            rerun_info["result"] = "PASS" if all(checks.values()) else "FAIL"
            comparison = {
                "snapshot": str(snapshot),
                "run_1_started_at_utc": previous["started_at_utc"],
                "run_1_runtime_seconds": previous["runtime_seconds"],
                "run_2_started_at_utc": summary["started_at_utc"],
                "checks": checks,
                "result": rerun_info["result"],
                "run_1_digests": previous["logical_digests"],
                "run_2_digests": summary["logical_digests"],
                "run_1_row_counts": {
                    "silver_ratings_clean": previous["quality"]["ratings"]["clean_rows"],
                    "silver_movies_clean": previous["quality"]["movies"]["clean_rows"],
                    "gold_movie_kpi": previous["quality"]["gold"]["movie_kpi"]["rows"],
                    "gold_yearly_movie_kpi": previous["quality"]["gold"]["yearly_movie_kpi"]["rows"],
                    "gold_yearly_summary": previous["quality"]["gold"]["yearly_summary"]["rows"],
                },
                "run_2_row_counts": {
                    "silver_ratings_clean": rq["clean_rows"],
                    "silver_movies_clean": mq["clean_rows"],
                    "gold_movie_kpi": int(mk_agg["rows"]),
                    "gold_yearly_movie_kpi": int(ymk_agg["rows"]),
                    "gold_yearly_summary": int(ys_agg["rows"]),
                },
            }
            if rerun_info["result"] != "PASS":
                write_json(evidence_root / "rerun_comparison.json", comparison)
                raise ValueError("Rerun FAILED: kết quả logic khác với lần chạy trước!")
        else:
            rerun_info["result"] = (
                "FIRST RUN — chạy lại cùng lệnh và snapshot để kiểm tra rerun"
            )
            comparison = None

        summary["rerun_check"] = rerun_info
        summary["runtime_seconds"] = round(time.perf_counter() - started, 3)
        summary["status"] = "success"

        if comparison is not None:
            comparison["run_2_runtime_seconds"] = summary["runtime_seconds"]
            write_json(evidence_root / "rerun_comparison.json", comparison)

        write_json(evidence_root / "quality.json", quality_report)
        write_json(summary_path, summary)

        logger.info("[RERUN] %s", rerun_info["result"])
        logger.info(
            "[SUCCESS] runtime=%.3fs | output=%s | evidence=%s",
            summary["runtime_seconds"],
            output_root,
            evidence_root,
        )
        return summary
    except Exception as exc:
        summary.update(
            status="failed",
            error=str(exc),
            runtime_seconds=round(time.perf_counter() - started, 3),
        )
        write_json(summary_path, summary)
        logger.exception("[FAILED] Pipeline gặp lỗi")
        raise
    finally:
        if spark is not None:
            spark.stop()
        for handler in logger.handlers[:]:
            handler.close()
            logger.removeHandler(handler)


if __name__ == "__main__":
    run_pipeline(parse_args())
