"""Checkpoint 6: Unified One-Command End-to-End Pipeline (Ingest Verify -> Process -> Store -> Serve -> Monitor).

Một lệnh chạy trọn luồng từ cấu hình JSON (config/pipeline_config.json hoặc config/fixture_config.json):
1. Config & Bronze Contract Validation (Fail-Fast: dừng trước khi đụng vào thư mục output nếu thiếu input hoặc sai config).
2. Spark Processing & Medallion Storage:
   - Bronze (read-only verified SHA-256)
   - Silver (Parquet Snappy, ratings partitionBy rating_year, movies unpartitioned, quarantine rejects/unmatched)
   - Gold (movie_kpi, yearly_movie_kpi, yearly_summary) + Quality Gate reconciliation
3. Serving Layer: Spark SQL Q1/Q2/Q3 trên Gold materialized + đối chiếu trực tiếp với Silver.
4. Structured Monitoring Log: ghi JSONL (run_id, timestamp, commit, snapshot, stages, counts, runtime, freshness, status, error; không chứa secrets).

Exit status:
- 0: toàn luồng thành công và PASS toàn bộ quality gate.
- 1: lỗi cấu hình, thiếu input, sai manifest, hoặc vi phạm quality gate (output cũ không bị hỏng khi fail-fast).

Ví dụ chạy FULL 25M:
    python src/run_e2e.py --config config/pipeline_config.json

Ví dụ chạy Fixture nhanh (~15s):
    python src/run_e2e.py --config config/fixture_config.json
"""

import argparse
import csv
import hashlib
import json
import platform
import subprocess
import sys
import time
import uuid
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
        "--config",
        type=Path,
        default=Path("config/pipeline_config.json"),
        help="Đường dẫn file cấu hình JSON",
    )
    parser.add_argument("--snapshot", type=str, default=None, help="Ghi đè đường dẫn snapshot")
    parser.add_argument("--output-root", type=str, default=None, help="Ghi đè thư mục output")
    parser.add_argument("--evidence-root", type=str, default=None, help="Ghi đè thư mục evidence")
    parser.add_argument("--monitoring-log", type=str, default=None, help="Ghi đè đường dẫn monitoring JSONL")
    parser.add_argument("--mode", choices=["full", "fixture"], default=None, help="Ghi đè chế độ chạy")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1])
    return parser.parse_args()


def get_git_commit(root: Path) -> str:
    try:
        res = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=5,
        )
        return res.stdout.strip() if res.returncode == 0 else "unknown"
    except Exception:
        return "unknown"


def resolve_path(project: Path, raw_value: str) -> Path:
    p = Path(raw_value)
    return p.resolve() if p.is_absolute() else (project / p).resolve()


def load_and_validate_config(args, project: Path) -> dict:
    cfg_path = resolve_path(project, str(args.config))
    if not cfg_path.is_file():
        raise ValueError(f"Không tìm thấy file cấu hình: {cfg_path}")
    cfg = json.loads(cfg_path.read_text(encoding="utf-8-sig"))
    if args.snapshot is not None:
        cfg["snapshot"] = args.snapshot
    if args.output_root is not None:
        cfg["output_root"] = args.output_root
    if args.evidence_root is not None:
        cfg["evidence_root"] = args.evidence_root
    if args.monitoring_log is not None:
        cfg["monitoring_log"] = args.monitoring_log
    if args.mode is not None:
        cfg["mode"] = args.mode

    required = ("mode", "snapshot", "output_root", "evidence_root", "master", "min_ratings", "serve_year", "min_year_ratings", "top_k")
    missing = [k for k in required if k not in cfg or cfg[k] is None]
    if missing:
        raise ValueError(f"Cấu hình thiếu khóa bắt buộc: {missing}")
    if cfg["mode"] not in ("full", "fixture"):
        raise ValueError(f"Chế độ mode không hợp lệ: {cfg['mode']}")
    if int(cfg["min_ratings"]) < 1 or int(cfg["min_year_ratings"]) < 1 or int(cfg["top_k"]) < 1:
        raise ValueError("min_ratings, min_year_ratings và top_k phải >= 1")
    if int(cfg.get("shuffle_partitions", 200)) < 1:
        raise ValueError("shuffle_partitions phải >= 1")

    cfg["_config_path"] = str(cfg_path)
    cfg["_snapshot_path"] = resolve_path(project, cfg["snapshot"])
    cfg["_output_path"] = resolve_path(project, cfg["output_root"])
    cfg["_evidence_path"] = resolve_path(project, cfg["evidence_root"])
    cfg["_monitoring_path"] = resolve_path(
        project, cfg.get("monitoring_log", "docs/evidence/checkpoint6/monitoring_log.jsonl")
    )
    return cfg


def verify_bronze_contract(snapshot: Path):
    manifest_path = snapshot / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Thiếu manifest.json tại snapshot: {snapshot}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    if manifest.get("status") != "success":
        raise ValueError("Bronze manifest chưa có status=success")
    declared = {item["path"]: item for item in manifest.get("files", [])}
    inputs = {}
    for name in ("ratings", "movies"):
        rel = f"ml-25m/{name}.csv"
        if rel not in declared:
            raise ValueError(f"Manifest thiếu khai báo {rel}")
        fpath = snapshot / rel
        if not fpath.is_file():
            raise FileNotFoundError(f"Thiếu file dữ liệu nguồn: {fpath}")
        expected = declared[rel]
        actual_bytes = fpath.stat().st_size
        actual_hash = sha256_file(fpath)
        if actual_bytes != expected["bytes"] or actual_hash != expected["sha256"]:
            raise ValueError(f"Checksum/kích thước không khớp manifest cho {rel}")
        inputs[name] = {"path": str(fpath), "bytes": actual_bytes, "sha256": actual_hash}
    cutoff = datetime.fromisoformat(manifest["ingested_at_utc"].replace("Z", "+00:00"))
    if cutoff.tzinfo is None:
        raise ValueError("ingested_at_utc phải có múi giờ UTC")
    return manifest, inputs, int(cutoff.timestamp())


def ordered_table_digest(df, order_cols):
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


def same_df(df_a, df_b, columns):
    a = df_a.select(*columns)
    b = df_b.select(*columns)
    return a.exceptAll(b).limit(1).count() == 0 and b.exceptAll(a).limit(1).count() == 0


def dir_stats(path: Path):
    files = [f for f in path.rglob("part-*") if f.is_file() and not f.name.endswith(".crc")]
    total = sum(f.stat().st_size for f in files)
    return {"files": len(files), "bytes": total, "mb": round(total / (1024 * 1024), 4)}


def append_monitoring_log(log_path: Path, event: dict):
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(event, ensure_ascii=False) + "\n")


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


def main():
    args = parse_args()
    project = args.project_root.resolve()
    run_id = "e2e_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    started_utc = datetime.now(timezone.utc).isoformat()
    t_all = time.perf_counter()
    git_commit = get_git_commit(project)

    monitoring_path = resolve_path(
        project,
        args.monitoring_log or "docs/evidence/checkpoint6/monitoring_log.jsonl",
    )
    stages = {}
    spark = None
    cfg = None

    try:
        # ------------------------------------------------------------------
        # STAGE 1: CONFIG & BRONZE VERIFICATION (FAIL-FAST BEFORE WRITING)
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        cfg = load_and_validate_config(args, project)
        monitoring_path = cfg["_monitoring_path"]
        manifest, bronze_inputs, cutoff = verify_bronze_contract(cfg["_snapshot_path"])
        stages["ingest_verify"] = {
            "status": "SUCCESS",
            "elapsed_s": round(time.perf_counter() - t0, 3),
            "bronze_bytes": sum(x["bytes"] for x in bronze_inputs.values()),
            "source_run_id": manifest["run_id"],
        }
        print(f"[{run_id}] [STAGE 1/3 ingest_verify] PASS | snapshot={manifest['run_id']}", flush=True)

        # ------------------------------------------------------------------
        # STAGE 2: SPARK PROCESS -> SILVER -> GOLD + QUALITY GATE
        # ------------------------------------------------------------------
        t1 = time.perf_counter()
        shuffle_parts = int(cfg.get("shuffle_partitions", 200))
        codec = cfg.get("parquet_codec", "snappy")
        spark = (
            SparkSession.builder.master(cfg["master"])
            .appName(f"MovieLensE2E_{run_id}")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.csv.parser.columnPruning.enabled", "false")
            .config("spark.sql.parquet.compression.codec", codec)
            .config("spark.sql.shuffle.partitions", str(shuffle_parts))
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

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
        movies_raw = read_bronze_csv(spark, bronze_inputs["movies"]["path"], movie_schema, multiline=True)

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
                "empty_title": F.col("title").isNull() | (F.length(F.trim("title")) == 0),
                "empty_genres": F.col("genres").isNull() | (F.length(F.trim("genres")) == 0),
            },
            MOVIE_COLUMNS,
        )
        if cfg["mode"] == "full" and (rq["input_rows"] != 25000095 or mq["input_rows"] != 62423):
            raise ValueError("Chế độ FULL yêu cầu đúng 25,000,095 ratings và 62,423 movies.")

        out_root = cfg["_output_path"]
        evid_root = cfg["_evidence_path"]
        silver_root = out_root / "silver"
        gold_root = out_root / "gold"
        evid_root.mkdir(parents=True, exist_ok=True)

        # Quarantine rejected rows
        rejected_r_path = silver_root / "rejected_ratings"
        rejected_m_path = silver_root / "rejected_movies"
        (
            ratings_raw.filter(~valid_r)
            .withColumn("rejection_reason", reasons_r)
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(rejected_r_path))
        )
        (
            movies_raw.filter(~valid_m)
            .withColumn("rejection_reason", reasons_m)
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(rejected_m_path))
        )

        # Write Silver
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
        repart_n = 32 if cfg["mode"] == "full" else 4
        ratings_clean_path = silver_root / "ratings_clean"
        movies_clean_path = silver_root / "movies_clean"
        (
            clean_r_df.repartition(repart_n, "rating_year")
            .write.mode("overwrite")
            .option("compression", codec)
            .partitionBy("rating_year")
            .parquet(str(ratings_clean_path))
        )
        (
            clean_m_df.coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(movies_clean_path))
        )

        # Verify persisted Silver
        silver_r = spark.read.parquet(str(ratings_clean_path)).select(*SILVER_RATINGS_COLUMNS)
        silver_m = spark.read.parquet(str(movies_clean_path)).select(*MOVIE_COLUMNS)
        rejected_r_df = spark.read.parquet(str(rejected_r_path))
        rejected_m_df = spark.read.parquet(str(rejected_m_path))

        rq["clean_rows"] = silver_r.count()
        rq["rejected_rows_persisted"] = rejected_r_df.count()
        rq["exact_duplicates_removed"] = rq["valid_rows_before_dedup"] - rq["clean_rows"]
        rq["duplicate_key_groups"] = duplicate_key_count(silver_r, ["userId", "movieId"])
        rq["rejection_reasons"] = sorted(
            [r["rejection_reason"] for r in rejected_r_df.select("rejection_reason").collect()]
        ) if rq["rejected_rows_persisted"] <= 50 else ["(>50 rows)"]

        mq["clean_rows"] = silver_m.count()
        mq["rejected_rows_persisted"] = rejected_m_df.count()
        mq["exact_duplicates_removed"] = mq["valid_rows_before_dedup"] - mq["clean_rows"]
        mq["duplicate_key_groups"] = duplicate_key_count(silver_m, ["movieId"])
        mq["rejection_reasons"] = sorted(
            [r["rejection_reason"] for r in rejected_m_df.select("rejection_reason").collect()]
        ) if mq["rejected_rows_persisted"] <= 50 else ["(>50 rows)"]

        assert rq["input_rows"] == rq["clean_rows"] + rq["rejected_rows_persisted"] + rq["exact_duplicates_removed"]
        assert mq["input_rows"] == mq["clean_rows"] + mq["rejected_rows_persisted"] + mq["exact_duplicates_removed"]
        assert rq["duplicate_key_groups"] == 0 and mq["duplicate_key_groups"] == 0

        # Enrich ratings x movies
        enriched_path = silver_root / "ratings_enriched"
        unmatched_path = silver_root / "unmatched_ratings"
        enriched_df = (
            silver_r.join(silver_m.withColumn("has_metadata", F.lit(True)), "movieId", "left")
            .withColumn("has_metadata", F.coalesce("has_metadata", F.lit(False)))
            .select(*SILVER_ENRICHED_COLUMNS)
        )
        (
            enriched_df.repartition(repart_n, "rating_year")
            .write.mode("overwrite")
            .option("compression", codec)
            .partitionBy("rating_year")
            .parquet(str(enriched_path))
        )
        silver_enriched = spark.read.parquet(str(enriched_path)).select(*SILVER_ENRICHED_COLUMNS)
        (
            silver_enriched.filter(~F.col("has_metadata"))
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(unmatched_path))
        )

        j_agg = (
            silver_enriched.agg(
                F.count("*").alias("joined_rows"),
                F.sum(F.when(~F.col("has_metadata"), 1).otherwise(0)).alias("unmatched_rows"),
                F.sum(F.when(F.col("has_metadata"), F.col("rating")).otherwise(0.0)).alias("matched_rating_sum"),
            )
            .first()
            .asDict()
        )
        join_stats = {
            "joined_rows": int(j_agg["joined_rows"]),
            "unmatched_rows": int(j_agg["unmatched_rows"] or 0),
            "matched_rows": int(j_agg["joined_rows"]) - int(j_agg["unmatched_rows"] or 0),
            "matched_rating_sum": float(j_agg["matched_rating_sum"] or 0.0),
        }
        assert join_stats["joined_rows"] == rq["clean_rows"]

        # Gold tables
        matched_silver = silver_enriched.filter(F.col("has_metadata"))
        movie_kpi_path = gold_root / "movie_kpi"
        yearly_movie_kpi_path = gold_root / "yearly_movie_kpi"
        yearly_summary_path = gold_root / "yearly_summary"

        (
            matched_silver.groupBy("movieId", "title", "genres")
            .agg(
                F.count("*").alias("rating_count"),
                F.sum("rating").alias("rating_sum"),
                F.avg("rating").alias("avg_rating"),
                F.count("*").alias("user_count"),
                F.min("rating_year").alias("first_rating_year"),
                F.max("rating_year").alias("last_rating_year"),
            )
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(movie_kpi_path))
        )
        (
            matched_silver.groupBy("rating_year", "movieId", "title", "genres")
            .agg(
                F.count("*").alias("rating_count"),
                F.sum("rating").alias("rating_sum"),
                F.avg("rating").alias("avg_rating"),
                F.count("*").alias("user_count"),
            )
            .coalesce(4 if cfg["mode"] == "full" else 1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(yearly_movie_kpi_path))
        )
        gold_mk = spark.read.parquet(str(movie_kpi_path))
        gold_ymk = spark.read.parquet(str(yearly_movie_kpi_path))
        (
            gold_ymk.groupBy("rating_year")
            .agg(
                F.sum("rating_count").alias("total_ratings"),
                F.count("*").alias("distinct_movies"),
                F.sum("rating_sum").alias("rating_sum"),
            )
            .withColumn("avg_rating", F.col("rating_sum") / F.col("total_ratings"))
            .orderBy("rating_year")
            .coalesce(1)
            .write.mode("overwrite")
            .option("compression", codec)
            .parquet(str(yearly_summary_path))
        )
        gold_ys = spark.read.parquet(str(yearly_summary_path))

        # Quality Gate Reconciliation
        mk_tot = gold_mk.agg(
            F.count("*").alias("rows"),
            F.countDistinct("movieId").alias("keys"),
            F.sum("rating_count").alias("rc"),
            F.sum("rating_sum").alias("rs"),
        ).first().asDict()
        ymk_tot = gold_ymk.agg(
            F.count("*").alias("rows"),
            F.sum("rating_count").alias("rc"),
            F.sum("rating_sum").alias("rs"),
        ).first().asDict()
        ymk_keys = gold_ymk.select("rating_year", "movieId").distinct().count()
        ys_tot = gold_ys.agg(
            F.count("*").alias("rows"),
            F.countDistinct("rating_year").alias("keys"),
            F.sum("total_ratings").alias("rc"),
            F.sum("rating_sum").alias("rs"),
        ).first().asDict()

        assert int(mk_tot["rows"]) == int(mk_tot["keys"])
        assert int(ymk_tot["rows"]) == ymk_keys
        assert int(ys_tot["rows"]) == int(ys_tot["keys"])
        assert int(mk_tot["rc"]) == int(ymk_tot["rc"]) == int(ys_tot["rc"]) == join_stats["matched_rows"]
        assert float(mk_tot["rs"]) == float(ymk_tot["rs"]) == float(ys_tot["rs"]) == join_stats["matched_rating_sum"]

        cross_gold_ok = same_df(
            gold_ymk.groupBy("movieId").agg(F.sum("rating_count").alias("rating_count"), F.sum("rating_sum").alias("rating_sum")),
            gold_mk.select("movieId", "rating_count", "rating_sum"),
            ["movieId", "rating_count", "rating_sum"],
        )
        assert cross_gold_ok, "Cross-Gold reconciliation FAILED"

        cp3_compat_sha = stats_digest(
            gold_mk.select("movieId", "title", "genres", "rating_count", "avg_rating", "user_count")
        )
        if cfg["mode"] == "full":
            assert cp3_compat_sha == CP3_CP4_EXPECTED_MOVIE_STATS_SHA256

        # Logical digests
        silver_fp = silver_r.groupBy("rating_year").agg(
            F.count("*").alias("rows"),
            F.sum("rating").alias("rating_sum"),
            F.sum(F.col("userId").cast("long")).alias("u_sum"),
            F.sum(F.col("movieId").cast("long")).alias("m_sum"),
        )
        digests = {
            "silver_ratings_by_year_sha256": ordered_table_digest(silver_fp, ["rating_year"]),
            "silver_movies_sha256": ordered_table_digest(silver_m, ["movieId"]),
            "gold_movie_kpi_sha256": ordered_table_digest(gold_mk, ["movieId"]),
            "gold_yearly_movie_kpi_sha256": ordered_table_digest(gold_ymk, ["rating_year", "movieId"]),
            "gold_yearly_summary_sha256": ordered_table_digest(gold_ys, ["rating_year"]),
            "cp3_cp4_compat_sha256": cp3_compat_sha,
        }

        # Verify Bronze post-run immutability
        _, bronze_post, _ = verify_bronze_contract(cfg["_snapshot_path"])
        assert bronze_post == bronze_inputs, "Bronze mutated!"

        stages["process_and_store"] = {
            "status": "SUCCESS",
            "elapsed_s": round(time.perf_counter() - t1, 3),
            "silver_ratings_rows": rq["clean_rows"],
            "silver_movies_rows": mq["clean_rows"],
            "gold_movie_kpi_rows": int(mk_tot["rows"]),
            "gold_yearly_movie_kpi_rows": int(ymk_tot["rows"]),
            "gold_yearly_summary_rows": int(ys_tot["rows"]),
        }
        print(
            f"[{run_id}] [STAGE 2/3 process_and_store] PASS | "
            f"clean_r={rq['clean_rows']} rej_r={rq['rejected_rows_persisted']} dup_r={rq['exact_duplicates_removed']} | "
            f"matched={join_stats['matched_rows']} unmatched={join_stats['unmatched_rows']} | "
            f"gold_sum={join_stats['matched_rating_sum']}",
            flush=True,
        )

        # ------------------------------------------------------------------
        # STAGE 3: SERVING QUERIES (SPARK SQL ON GOLD + VERIFY VS SILVER)
        # ------------------------------------------------------------------
        t2 = time.perf_counter()
        gold_ymk.createOrReplaceTempView("yearly_movie_kpi")
        gold_mk.createOrReplaceTempView("movie_kpi")
        gold_ys.createOrReplaceTempView("yearly_summary")

        year = int(cfg["serve_year"])
        min_yr = int(cfg["min_year_ratings"])
        min_all = int(cfg["min_ratings"])
        top_k = int(cfg["top_k"])

        sql_q1 = (
            f"SELECT movieId, title, genres, rating_count, rating_sum, "
            f"ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating, user_count "
            f"FROM yearly_movie_kpi "
            f"WHERE rating_year = {year} AND rating_count >= {min_yr} "
            f"ORDER BY avg_rating DESC, rating_count DESC, movieId ASC LIMIT {top_k}"
        )
        q1_t0 = time.perf_counter()
        q1_rows = [r.asDict() for r in spark.sql(sql_q1).collect()]
        q1_elapsed = round(time.perf_counter() - q1_t0, 4)

        sql_q2 = (
            f"SELECT movieId, title, genres, rating_count, rating_sum, "
            f"ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating, user_count "
            f"FROM movie_kpi WHERE rating_count >= {min_all} "
            f"ORDER BY avg_rating DESC, rating_count DESC, movieId ASC LIMIT {top_k}"
        )
        q2_rows = [r.asDict() for r in spark.sql(sql_q2).collect()]

        sql_q3 = (
            "SELECT rating_year, total_ratings, distinct_movies, rating_sum, "
            "ROUND(avg_rating, 4) AS avg_rating_rounded, avg_rating "
            "FROM yearly_summary ORDER BY rating_year ASC"
        )
        q3_rows = [r.asDict() for r in spark.sql(sql_q3).collect()]

        # Verify Q1 Gold serving matches direct Silver query
        silver_q1_rows = [
            r.asDict()
            for r in (
                matched_silver.filter(F.col("rating_year") == year)
                .groupBy("movieId", "title", "genres")
                .agg(
                    F.count("*").alias("rating_count"),
                    F.sum("rating").alias("rating_sum"),
                    F.avg("rating").alias("avg_rating"),
                    F.count("*").alias("user_count"),
                )
                .withColumn("avg_rating_rounded", F.round("avg_rating", 4))
                .filter(F.col("rating_count") >= min_yr)
                .orderBy(F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId"))
                .limit(top_k)
                .collect()
            )
        ]
        assert len(q1_rows) == len(silver_q1_rows)
        for a, b in zip(q1_rows, silver_q1_rows):
            for k in ("movieId", "title", "genres", "rating_count", "user_count"):
                assert a[k] == b[k]
            assert abs(float(a["rating_sum"]) - float(b["rating_sum"])) <= 1e-12
            assert abs(float(a["avg_rating"]) - float(b["avg_rating"])) <= 1e-12

        stages["serve"] = {
            "status": "SUCCESS",
            "elapsed_s": round(time.perf_counter() - t2, 3),
            "q1_gold_elapsed_s": q1_elapsed,
            "q1_rows": len(q1_rows),
            "q2_rows": len(q2_rows),
            "q3_rows": len(q3_rows),
            "q1_verified_against_silver": True,
        }
        print(
            f"[{run_id}] [STAGE 3/3 serve] PASS | q1_rows={len(q1_rows)} ({q1_elapsed}s) | "
            f"top1={q1_rows[0]['title'] if q1_rows else 'N/A'}",
            flush=True,
        )

        # Write run manifest & serving output
        total_runtime = round(time.perf_counter() - t_all, 3)
        finished_utc = datetime.now(timezone.utc).isoformat()
        run_summary = {
            "run_id": run_id,
            "status": "SUCCESS",
            "mode": cfg["mode"],
            "git_commit": git_commit,
            "started_at_utc": started_utc,
            "finished_at_utc": finished_utc,
            "freshness_snapshot_utc": manifest["ingested_at_utc"],
            "total_runtime_seconds": total_runtime,
            "config": {k: v for k, v in cfg.items() if not k.startswith("_")},
            "environment": {
                "python": platform.python_version(),
                "os": platform.platform(),
                "spark": spark.version,
                "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                "master": spark.sparkContext.master,
                "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
                "parquet_codec": codec,
            },
            "stages": stages,
            "quality": {
                "bronze_immutable": True,
                "ratings": rq,
                "movies": mq,
                "join": join_stats,
                "gold": {
                    "movie_kpi_rows": int(mk_tot["rows"]),
                    "yearly_movie_kpi_rows": int(ymk_tot["rows"]),
                    "yearly_summary_rows": int(ys_tot["rows"]),
                    "total_rating_count": int(mk_tot["rc"]),
                    "total_rating_sum": float(mk_tot["rs"]),
                    "cross_gold_reconciled": cross_gold_ok,
                },
            },
            "storage_stats": {
                "silver_ratings_clean": dir_stats(ratings_clean_path),
                "silver_movies_clean": dir_stats(movies_clean_path),
                "silver_ratings_enriched": dir_stats(enriched_path),
                "gold_movie_kpi": dir_stats(movie_kpi_path),
                "gold_yearly_movie_kpi": dir_stats(yearly_movie_kpi_path),
                "gold_yearly_summary": dir_stats(yearly_summary_path),
            },
            "logical_digests": digests,
            "serving": {
                "q1_year": year,
                "q1_min_ratings": min_yr,
                "q1_rows": q1_rows,
                "q2_rows": q2_rows,
                "q3_rows": q3_rows,
                "q1_verified_against_silver": True,
            },
        }
        write_json(evid_root / "e2e_run_summary.json", run_summary)
        write_json(evid_root / "serving_q1.json", {"run_id": run_id, "sql": sql_q1, "rows": q1_rows})

        # Structured monitoring log entry (no secrets / no PII)
        mon_event = {
            "run_id": run_id,
            "timestamp_utc": finished_utc,
            "git_commit": git_commit,
            "mode": cfg["mode"],
            "config_file": Path(cfg["_config_path"]).name,
            "snapshot_id": manifest["run_id"],
            "freshness_utc": manifest["ingested_at_utc"],
            "input_ratings": rq["input_rows"],
            "accepted_ratings": rq["clean_rows"],
            "rejected_ratings": rq["rejected_rows_persisted"],
            "duplicates_removed": rq["exact_duplicates_removed"],
            "unmatched_ratings": join_stats["unmatched_rows"],
            "gold_movie_kpi_rows": int(mk_tot["rows"]),
            "gold_rating_sum": float(mk_tot["rs"]),
            "serving_q1_rows": len(q1_rows),
            "serving_q1_elapsed_s": q1_elapsed,
            "total_runtime_s": total_runtime,
            "status": "SUCCESS",
            "error": None,
        }
        append_monitoring_log(monitoring_path, mon_event)
        print(f"[{run_id}] [E2E SUCCESS] total_runtime={total_runtime}s | evidence={evid_root}", flush=True)
        return 0
    except Exception as exc:
        total_runtime = round(time.perf_counter() - t_all, 3)
        mon_event = {
            "run_id": run_id,
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "git_commit": git_commit,
            "mode": cfg["mode"] if cfg else (args.mode or "unknown"),
            "config_file": Path(args.config).name,
            "snapshot_id": Path(cfg["snapshot"]).name if cfg else (args.snapshot or "unknown"),
            "total_runtime_s": total_runtime,
            "status": "FAILED",
            "error": f"{type(exc).__name__}: {exc}",
        }
        append_monitoring_log(monitoring_path, mon_event)
        print(f"[{run_id}] [E2E FAILED] {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
