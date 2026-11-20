"""Checkpoint 3: MovieLens raw -> clean -> join -> movie statistics.

Chạy từ thư mục dự án:
python src/pipeline.py --snapshot data/raw/movielens25m/ingest_date=.../run_...
"""

import argparse
import json
import logging
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

from quality_report import (
    check_quality, duplicate_key_count, save_plan, save_preview,
    save_schema, sha256_file, stats_digest, write_json,
)


RATING_COLUMNS = ["userId", "movieId", "rating", "timestamp"]
MOVIE_COLUMNS = ["movieId", "title", "genres"]


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True, help="Thư mục run_... có manifest.json")
    parser.add_argument("--min-ratings", type=int, default=50, help="Ngưỡng lượt đánh giá khi xếp hạng")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--demo", action="store_true", help="Dữ liệu thử, không dùng làm evidence 25M")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    if args.min_ratings < 1:
        parser.error("--min-ratings phải >= 1")
    return args


def read_input_contract(snapshot):
    manifest_path = snapshot / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
    if manifest.get("status") != "success":
        raise ValueError("Snapshot chưa có manifest status=success")
    declared = {item["path"]: item for item in manifest["files"]}
    inputs = {}
    for name in ["ratings", "movies"]:
        relative = f"ml-25m/{name}.csv"
        path = snapshot / relative
        expected = declared[relative]
        actual_hash = sha256_file(path)
        if path.stat().st_size != expected["bytes"] or actual_hash != expected["sha256"]:
            raise ValueError(f"Raw không khớp manifest: {path}")
        inputs[name] = {"path": str(path), "bytes": path.stat().st_size, "sha256": actual_hash}
    cutoff = datetime.fromisoformat(manifest["ingested_at_utc"].replace("Z", "+00:00"))
    if cutoff.tzinfo is None:
        raise ValueError("ingested_at_utc phải có múi giờ")
    return manifest, inputs, int(cutoff.timestamp())


def read_csv(spark, path, schema, multiline=False):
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


def write_parquet(df, path):
    df.write.mode("overwrite").parquet(str(path))


def write_report(path, summary):
    r, m = summary["ratings"], summary["movies"]
    j, a = summary["join"], summary["aggregation"]
    env = summary["environment"]
    text = f"""# Checkpoint 3 MovieLens Spark Processing Pipeline

Trạng thái: **{summary['status']}**. Phạm vi: **{summary['scope']}**.
Đây là số liệu của lần chạy {summary['started_at_utc']}, không phải số liệu điền sẵn.

## Slide 1 Thông tin nhóm
Nhóm và thành viên: điền theo danh sách chính thức.
Repo: https://github.com/khoela/movielens-bigdata
Commit bàn giao: điền sau khi commit.

## Slide 2 Pipeline architecture
Snapshot: `{summary['snapshot']}`.
CSV có schema -> kiểm tra và cách ly invalid -> loại trùng hoàn toàn ->
kiểm tra uniqueness -> clean Parquet -> left join -> enriched Parquet ->
tổng hợp các lượt đánh giá matched -> movie_stats Parquet và preview CSV.
Input: 2 CSV, {summary['input_size_bytes']:,} bytes.

## Slide 3 Input schema và transformations
Grain ratings: một lượt đánh giá, business key mong đợi (userId, movieId).
Grain movies: một phim, key movieId.
Schema: xem schemas.txt trong thư mục evidence.

| Dataset | Input | Invalid | Valid trước dedup | Trùng hoàn toàn bị loại | Clean |
| --- | ---: | ---: | ---: | ---: | ---: |
| ratings | {r['input_rows']} | {r['invalid_rows']} | {r['valid_rows_before_dedup']} | {r['exact_duplicates_removed']} | {r['clean_rows']} |
| movies | {m['input_rows']} | {m['invalid_rows']} | {m['valid_rows_before_dedup']} | {m['exact_duplicates_removed']} | {m['clean_rows']} |

Transform: lọc invalid, dropDuplicates trên toàn bộ cột nghiệp vụ,
trim title/genres, đổi timestamp Unix sang UTC và tạo rating_year.
Ratings phải thuộc 0.5, 1.0, ..., 5.0; ID dương; timestamp > 0 và <= thời điểm ingest.
Nếu sau exact dedup vẫn có nhiều record cùng key thì dừng, không chọn tùy ý.
Các chỉ số vi phạm quy tắc có thể chồng lấp; không cộng chúng để tính invalid.

## Slide 4 Join và chất lượng
Left join ratings với movies theo movieId, quan hệ many-to-one.
Duplicate key groups phía movies sau dedup: {m['duplicate_key_groups']}.
Duplicate pair groups phía ratings sau dedup: {r['duplicate_key_groups']}.
Before left: {r['clean_rows']}; before right: {m['clean_rows']}.
After join: {j['joined_rows']}; matched: {j['matched_rows']}.
Unmatched: {j['unmatched_rows']} ({j['unmatched_rate_pct']:.6f}%).
Policy: giữ mọi rating hợp lệ trong enriched với cờ has_metadata,
lưu unmatched riêng; KPI và preview xếp hạng chỉ dùng matched.

## Slide 5 Aggregation và output
Group keys: movieId, title, genres. Grain: một phim có ít nhất một rating matched.
Metrics: rating_count=count(*), avg_rating=avg(rating), user_count=count(*) (uniqueness(userId,movieId) đã được kiểm tra).
Số phim trong movie_stats: {a['movie_stats_rows']}.
Tổng rating_count: {a['total_rating_count']}, phải bằng matched_rows={j['matched_rows']}.
Ngưỡng xếp hạng: rating_count >= {summary['parameters']['min_ratings']}.
Số phim đủ ngưỡng: {a['eligible_movies']}.
Câu hỏi: phim nào được đánh giá nhiều, phim nào có điểm cao với đủ lượt đánh giá?
Đây là KPI cho phân tích/fallback sau này, chưa phải Top-10 cá nhân hóa bằng ALS.
Output root: `{summary['output_root']}`. Format chính: Parquet. Write mode: overwrite theo snapshot.
Preview: top_rated_movies.csv và most_rated_movies.csv trong evidence.

## Slide 6 Baseline explain và next action
Runtime: {summary['runtime_seconds']} giây.
Phạm vi đo: khởi động Spark, kiểm tra hash input, quality, transform, join,
ghi và đọc lại output, kiểm tra KPI, tạo preview và hash KPI; không gồm spark.stop().
Input bytes: {summary['input_size_bytes']}.
Input partitions: {summary['partitions']}.
Environment: {json.dumps(env, ensure_ascii=False)}.
Execution plan: explain_join.txt và explain_aggregation.txt, dùng explain(formatted).
Đọc các node Exchange / SortMergeJoin / BroadcastHashJoin thực tế trong các file này.
Đây là plan của DataFrame ở các stage trước khi ghi, không phải toàn bộ event log thực thi.
Không thêm cache, repartition hoặc broadcast hint. Spark có thể tự chọn AQE/broadcast.
Rerun check: {json.dumps(summary['rerun_check'], ensure_ascii=False)}.
Hash movie_stats: {a['movie_stats_sha256']}.
Blocker: không có lỗi chặn trong lần chạy thành công này; ghi thêm vấn đề thực tế nếu có.
Next actions: điền owner và deadline sau khi nhóm thống nhất.
1. Chạy lại cùng snapshot/config/code để đối chiếu rerun.
2. Hoàn thiện slide bằng evidence thật và chốt commit.
3. Buổi 9–10: khảo sát shuffle/partition, tối ưu rồi so với baseline.

## Evidence
Thư mục: `{summary['evidence_root']}`.
quality.json, summary.json, schemas.txt, pipeline.log,
explain_join.txt, explain_aggregation.txt, top_rated_movies.csv,
most_rated_movies.csv, unmatched_sample.csv.
"""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def run(args):
    started = time.perf_counter()
    project = args.project_root.resolve()
    snapshot = Path(args.snapshot)
    if not snapshot.is_absolute():
        snapshot = project / snapshot
    snapshot = snapshot.resolve()
    scope = "DEMO — không dùng làm kết quả toàn bộ MovieLens 25M" if args.demo else "FULL MovieLens 25M"
    folder = ("demo_" if args.demo else "") + snapshot.name
    output = project / "output" / "checkpoint3" / folder
    evidence = project / "docs" / "evidence" / "checkpoint3" / folder
    evidence.mkdir(parents=True, exist_ok=True)
    summary_path = evidence / "summary.json"
    previous = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.exists() else None
    summary = {
        "status": "running", "scope": scope, "snapshot": str(snapshot),
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "output_root": str(output), "evidence_root": str(evidence),
        "parameters": {"min_ratings": args.min_ratings, "master": args.master, "demo": args.demo},
    }
    write_json(summary_path, summary)
    logger = logging.getLogger("checkpoint3")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    for handler in [logging.StreamHandler(sys.stdout), logging.FileHandler(evidence / "pipeline.log", mode="w", encoding="utf-8")]:
        handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
        logger.addHandler(handler)
    spark = None
    try:
        logger.info("[START] scope=%s snapshot=%s", scope, snapshot)
        spark = (
            SparkSession.builder.master(args.master).appName("MovieLensCheckpoint3")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.csv.parser.columnPruning.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        manifest, inputs, cutoff = read_input_contract(snapshot)
        summary["inputs"] = inputs
        summary["input_size_bytes"] = sum(item["bytes"] for item in inputs.values())
        summary["source_run_id"] = manifest["run_id"]
        summary["code_sha256"] = {name: sha256_file(Path(__file__).with_name(name)) for name in ["pipeline.py", "quality_report.py"]}
        summary["environment"] = {
            "python": platform.python_version(), "os": platform.platform(), "spark": spark.version,
            "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
            "master": spark.sparkContext.master,
            "timezone": spark.conf.get("spark.sql.session.timeZone"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "auto_broadcast_threshold": spark.conf.get("spark.sql.autoBroadcastJoinThreshold"),
            "driver_memory": spark.sparkContext.getConf().get("spark.driver.memory", "1g (default)"),
        }
        rating_schema = StructType([
            StructField("userId", IntegerType()), StructField("movieId", IntegerType()),
            StructField("rating", DoubleType()), StructField("timestamp", LongType()),
            StructField("_corrupt_record", StringType()),
        ])
        movie_schema = StructType([
            StructField("movieId", IntegerType()), StructField("title", StringType()),
            StructField("genres", StringType()), StructField("_corrupt_record", StringType()),
        ])
        ratings = read_csv(spark, inputs["ratings"]["path"], rating_schema)
        movies = read_csv(spark, inputs["movies"]["path"], movie_schema, multiline=True)
        summary["partitions"] = {"ratings_input": ratings.rdd.getNumPartitions(), "movies_input": movies.rdd.getNumPartitions()}
        rq, valid_r, reasons_r = check_quality(ratings, {
            "parse_error": F.col("_corrupt_record").isNotNull(),
            "invalid_userId": F.col("userId").isNull() | (F.col("userId") <= 0),
            "invalid_movieId": F.col("movieId").isNull() | (F.col("movieId") <= 0),
            "invalid_rating": F.col("rating").isNull() | ~F.col("rating").isin([i / 2 for i in range(1, 11)]),
            "invalid_timestamp": F.col("timestamp").isNull() | (F.col("timestamp") <= 0) | (F.col("timestamp") > cutoff),
        }, RATING_COLUMNS)
        mq, valid_m, reasons_m = check_quality(movies, {
            "parse_error": F.col("_corrupt_record").isNotNull(),
            "invalid_movieId": F.col("movieId").isNull() | (F.col("movieId") <= 0),
            "empty_title": F.col("title").isNull() | (F.length(F.trim("title")) == 0),
            "empty_genres": F.col("genres").isNull() | (F.length(F.trim("genres")) == 0),
        }, MOVIE_COLUMNS)
        summary.update(ratings=rq, movies=mq)
        write_json(evidence / "quality.json", {"ratings": rq, "movies": mq})
        logger.info("[INPUT] ratings=%s movies=%s", rq, mq)
        if not args.demo and (rq["input_rows"] != 25000095 or mq["input_rows"] != 62423):
            raise ValueError("Input không đúng count MovieLens 25M. Dùng --demo chỉ khi thử dữ liệu nhỏ.")
        for name, df, condition, reasons in [
            ("ratings", ratings, valid_r, reasons_r), ("movies", movies, valid_m, reasons_m),
        ]:
            write_parquet(df.filter(~condition).withColumn("rejection_reason", reasons), output / f"rejected_{name}")
        clean_r = (
            ratings.filter(valid_r).select(*RATING_COLUMNS).dropDuplicates(RATING_COLUMNS)
            .withColumn("rating_ts_utc", F.from_unixtime("timestamp").cast("timestamp"))
            .withColumn("rating_year", F.year("rating_ts_utc"))
        )
        clean_m = (
            movies.filter(valid_m).select(*MOVIE_COLUMNS)
            .withColumn("title", F.trim("title")).withColumn("genres", F.trim("genres"))
            .dropDuplicates(MOVIE_COLUMNS)
        )
        for name, df, quality, keys in [
            ("ratings", clean_r, rq, ["userId", "movieId"]), ("movies", clean_m, mq, ["movieId"]),
        ]:
            path = output / f"clean_{name}"
            write_parquet(df, path)
            saved = spark.read.parquet(str(path))
            quality["clean_rows"] = saved.count()
            quality["exact_duplicates_removed"] = quality["valid_rows_before_dedup"] - quality["clean_rows"]
            quality["duplicate_key_groups"] = duplicate_key_count(saved, keys)
            if quality["duplicate_key_groups"]:
                raise ValueError(f"{name}: key còn trùng sau dedup; cần quy tắc giải quyết xung đột.")
            if not quality["clean_rows"]:
                raise ValueError(f"{name}: không còn dòng hợp lệ")
        clean_r = spark.read.parquet(str(output / "clean_ratings"))
        clean_m = spark.read.parquet(str(output / "clean_movies"))
        logger.info("[CLEAN] ratings=%s movies=%s", rq, mq)
        joined = (
            clean_r.join(clean_m.withColumn("has_metadata", F.lit(True)), "movieId", "left")
            .withColumn("has_metadata", F.coalesce("has_metadata", F.lit(False)))
        )
        save_plan(joined, evidence / "explain_join.txt")
        write_parquet(joined, output / "ratings_enriched")
        enriched = spark.read.parquet(str(output / "ratings_enriched"))
        counts = enriched.agg(
            F.count("*").alias("joined_rows"),
            F.sum(F.when(~F.col("has_metadata"), 1).otherwise(0)).alias("unmatched_rows"),
        ).first().asDict()
        counts = {name: int(value or 0) for name, value in counts.items()}
        counts["matched_rows"] = counts["joined_rows"] - counts["unmatched_rows"]
        counts["unmatched_rate_pct"] = 100 * counts["unmatched_rows"] / counts["joined_rows"]
        summary["join"] = counts
        if counts["joined_rows"] != rq["clean_rows"]:
            raise ValueError("Join làm thay đổi số dòng ratings")
        unmatched = enriched.filter(~F.col("has_metadata"))
        write_parquet(unmatched, output / "unmatched_ratings")
        save_preview(unmatched, evidence / "unmatched_sample.csv", ["userId", "movieId"])
        logger.info("[JOIN] %s", counts)
        stats = (
            enriched.filter(F.col("has_metadata")).groupBy("movieId", "title", "genres")
            .agg(F.count("*").alias("rating_count"), F.avg("rating").alias("avg_rating"),
                 F.count("*").alias("user_count"))
        )
        save_plan(stats, evidence / "explain_aggregation.txt")
        write_parquet(stats, output / "movie_stats")
        saved_stats = spark.read.parquet(str(output / "movie_stats"))
        totals = saved_stats.agg(
            F.count("*").alias("movie_stats_rows"), F.sum("rating_count").alias("total_rating_count"),
            F.sum(F.when(F.col("rating_count") >= args.min_ratings, 1).otherwise(0)).alias("eligible_movies"),
        ).first().asDict()
        totals = {name: int(value or 0) for name, value in totals.items()}
        if totals["total_rating_count"] != counts["matched_rows"]:
            raise ValueError("Tổng rating_count khác matched_rows")
        eligible = saved_stats.filter(F.col("rating_count") >= args.min_ratings)
        save_preview(eligible, evidence / "top_rated_movies.csv", [F.desc("avg_rating"), F.desc("rating_count"), F.asc("movieId")])
        save_preview(saved_stats, evidence / "most_rated_movies.csv", [F.desc("rating_count"), F.desc("avg_rating"), F.asc("movieId")])
        totals["movie_stats_sha256"] = stats_digest(saved_stats)
        summary["aggregation"] = totals
        schema_parts = []
        for name, df in [("ratings_input", ratings), ("movies_input", movies), ("clean_ratings", clean_r), ("clean_movies", clean_m), ("ratings_enriched", enriched), ("movie_stats", saved_stats)]:
            temporary = evidence / f"schema_{name}.txt"
            save_schema(df, temporary)
            schema_parts.append(name + "\n" + temporary.read_text(encoding="utf-8"))
            temporary.unlink()
        (evidence / "schemas.txt").write_text("\n".join(schema_parts), encoding="utf-8")
        comparable = bool(previous and previous.get("status") == "success" and all(
            previous.get(key) == summary[key] for key in ["inputs", "parameters", "code_sha256", "environment"]
        ))
        rerun = {"comparable_previous_success": comparable}
        if comparable:
            rerun["quality_counts_equal"] = all(previous[key] == summary[key] for key in ["ratings", "movies", "join"])
            rerun["movie_stats_equal"] = previous["aggregation"] == summary["aggregation"]
            if not rerun["quality_counts_equal"] or not rerun["movie_stats_equal"]:
                raise ValueError("Rerun khác kết quả trước với cùng input/config/code/environment")
            rerun["result"] = "PASS"
        else:
            rerun["result"] = "FIRST RUN OR BASELINE CHANGED — chạy lại cùng điều kiện để kiểm tra"
        summary["rerun_check"] = rerun
        summary["runtime_seconds"] = round(time.perf_counter() - started, 3)
        summary["status"] = "success"
        write_json(evidence / "quality.json", {"ratings": rq, "movies": mq, "join": counts})
        write_json(summary_path, summary)
        report = project / "reports" / ("checkpoint3_demo.md" if args.demo else "checkpoint3.md")
        write_report(report, summary)
        logger.info("[AGG] %s", totals)
        logger.info("[BASELINE] elapsed_sec=%s", summary["runtime_seconds"])
        logger.info("[RERUN] %s", rerun["result"])
        logger.info("[SUCCESS] report=%s evidence=%s", report, evidence)
        return summary
    except Exception as error:
        summary.update(status="failed", error=str(error), runtime_seconds=round(time.perf_counter() - started, 3))
        write_json(summary_path, summary)
        logger.exception("[FAILED] Không dùng output/report cũ để báo cáo lần chạy này")
        raise
    finally:
        if spark is not None:
            spark.stop()
        for handler in logger.handlers[:]:
            handler.close()
            logger.removeHandler(handler)


if __name__ == "__main__":
    run(arguments())
