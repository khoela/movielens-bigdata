"""Các phép kiểm tra và hàm ghi evidence cho Checkpoint 3."""

import csv
import hashlib
import io
import json
from contextlib import redirect_stdout
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F


def sha256_file(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(
        json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False),
        encoding="utf-8",
    )


def check_quality(df, bad_conditions, required_columns):
    """Đếm toàn bộ dòng; một dòng có thể vi phạm nhiều quy tắc."""
    conditions = {
        name: F.coalesce(condition, F.lit(True))
        for name, condition in bad_conditions.items()
    }
    invalid = reduce(lambda left, right: left | right, conditions.values())
    expressions = [F.count("*").alias("input_rows")]
    expressions += [
        F.sum(F.when(condition, 1).otherwise(0)).alias(name)
        for name, condition in {**conditions, "invalid_rows": invalid}.items()
    ]
    expressions += [
        F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(f"null_{column}")
        for column in required_columns
    ]
    result = df.agg(*expressions).first().asDict()
    result = {name: int(value or 0) for name, value in result.items()}
    result["valid_rows_before_dedup"] = result["input_rows"] - result["invalid_rows"]
    reasons = F.concat_ws(
        ";", *[F.when(condition, F.lit(name)) for name, condition in conditions.items()]
    )
    return result, ~invalid, reasons


def duplicate_key_count(df, keys):
    """Số NHÓM khóa xuất hiện > 1 lần, không phải số dòng dư."""
    return df.groupBy(*keys).count().filter(F.col("count") > 1).count()


def save_schema(df, path):
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.printSchema()
    Path(path).write_text(buffer.getvalue(), encoding="utf-8")


def save_plan(df, path):
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.explain(mode="formatted")
    Path(path).write_text(buffer.getvalue(), encoding="utf-8")


def save_preview(df, path, order_by, limit=20):
    """Chỉ đưa tối đa 20 dòng lên driver để tạo CSV dễ mở trên Windows."""
    rows = df.orderBy(*order_by).limit(limit).collect()
    with open(path, "w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(df.columns)
        writer.writerows([[row[column] for column in df.columns] for row in rows])


def stats_digest(df):
    """Hash bảng KPI theo movieId để đối chiếu hai lần chạy cùng input."""
    digest = hashlib.sha256()
    for row in df.orderBy("movieId").toLocalIterator():
        record = json.dumps(
            row.asDict(), sort_keys=True, ensure_ascii=False,
            separators=(",", ":"), allow_nan=False,
        )
        digest.update((record + "\n").encode("utf-8"))
    return digest.hexdigest()
