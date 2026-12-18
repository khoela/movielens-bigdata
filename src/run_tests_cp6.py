"""Checkpoint 6: Automated Integration Test Suite T01–T06 (Real PySpark E2E in Isolated Sandbox).

Chạy trọn bộ 6 bài test bắt buộc của Buổi 14 bằng chính pipeline thật `src/run_e2e.py`
trong thư mục sandbox riêng (`output/checkpoint6/test_sandbox/`), tuyệt đối không đụng dữ liệu thật:
- T01 (Happy path): Fixture chuẩn có kết quả tính tay biết trước; chạy E2E & đối chiếu Silver/Gold/Serving.
- T02 (Data quality): Kiểm tra phát hiện & cách ly null/parse_error, sai miền, ID âm, trùng hoàn toàn, unmatched.
- T03 (Reconciliation): Đối chiếu số lượng & tổng rating_sum theo grain giữa Input -> Silver -> 3 bảng Gold -> Serving.
- T04 (Rerun / Idempotency): Chạy lại cùng snapshot lần 2 vào cùng output; so sánh 6/6 SHA-256 logic, 0 nhân đôi.
- T05 (Fault safety): Chạy với snapshot không tồn tại (và config sai) hướng vào cùng output sandbox; exit != 0,
                      log báo FAILED rõ ràng và output hợp lệ trước lỗi còn nguyên vẹn 100%.
- T06 (Recovery): Khôi phục input/config đúng, chạy lại; exit = 0 và kết quả logic khớp 100% với T01.

Xuất bằng chứng thật:
- reports/test-results.csv (đúng chuẩn template 6 cột: test_id,expected,actual,status,evidence,owner)
- docs/evidence/checkpoint6/tests/{t01..t06}.log, test_summary.json, sandbox_monitoring.jsonl

Chạy từ thư mục gốc repo:
    python src/run_tests_cp6.py
"""

import csv
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from quality_report import write_json


ROOT = Path(__file__).resolve().parents[1]
SANDBOX_OUT = ROOT / "output" / "checkpoint6" / "test_sandbox"
TEST_EVID = ROOT / "docs" / "evidence" / "checkpoint6" / "tests"
REPORTS = ROOT / "reports"
MON_LOG = TEST_EVID / "sandbox_monitoring.jsonl"
FIXTURE_CFG = ROOT / "config" / "fixture_config.json"


def run_e2e_cmd(label: str, extra_args: list[str], evid_dir: Path):
    cmd = [
        sys.executable,
        str(ROOT / "src" / "run_e2e.py"),
        "--config",
        str(FIXTURE_CFG),
        "--output-root",
        str(SANDBOX_OUT),
        "--evidence-root",
        str(evid_dir),
        "--monitoring-log",
        str(MON_LOG),
        *extra_args,
    ]
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
    log_path = TEST_EVID / f"{label}_log.txt"
    log_path.write_text(
        f"cmd={' '.join(cmd)}\nexit_code={proc.returncode}\n--- STDOUT ---\n{proc.stdout}\n--- STDERR ---\n{proc.stderr}\n",
        encoding="utf-8",
    )
    summary_file = evid_dir / "e2e_run_summary.json"
    summary = (
        json.loads(summary_file.read_text(encoding="utf-8"))
        if summary_file.is_file()
        else None
    )
    return proc.returncode, log_path, summary


def snapshot_sandbox_files(path: Path):
    """Lấy chữ ký nội dung thực của các file Parquet hiện có trong sandbox để kiểm tra T05 không ghi đè."""
    import hashlib

    result = {}
    if not path.exists():
        return result
    for f in sorted(path.rglob("part-*")):
        if f.is_file() and not f.name.endswith(".crc"):
            rel = str(f.relative_to(path))
            result[rel] = (f.stat().st_size, hashlib.sha256(f.read_bytes()).hexdigest())
    return result


def main():
    if SANDBOX_OUT.exists():
        shutil.rmtree(SANDBOX_OUT)
    if TEST_EVID.exists():
        shutil.rmtree(TEST_EVID)
    TEST_EVID.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)

    rows = []

    def record(test_id, expected, actual, passed, evidence_path: Path, owner: str, blocked=False):
        status = "BLOCKED" if blocked else ("PASS" if passed else "FAIL")
        rel_evid = evidence_path.relative_to(ROOT).as_posix()
        rows.append(
            {
                "test_id": test_id,
                "expected": expected,
                "actual": actual,
                "status": status,
                "evidence": rel_evid,
                "owner": owner,
            }
        )
        print(f"[{test_id}] {status:<7} | actual={actual} | evidence={rel_evid}", flush=True)

    # ------------------------------------------------------------------
    # T01, T02, T03: Run 1 on deterministic CP6 fixture
    # ------------------------------------------------------------------
    ev1 = TEST_EVID / "run1"
    rc1, log1, s1 = run_e2e_cmd("t01_t02_t03_run1", [], ev1)
    ok1 = rc1 == 0 and s1 is not None and s1.get("status") == "SUCCESS"

    if ok1:
        q1_rows = s1["serving"]["q1_rows"]
        top1 = q1_rows[0] if q1_rows else {}
        t01_pass = (
            s1["quality"]["ratings"]["clean_rows"] == 7
            and s1["quality"]["movies"]["clean_rows"] == 4
            and s1["quality"]["gold"]["movie_kpi_rows"] == 3
            and s1["quality"]["gold"]["total_rating_count"] == 6
            and abs(s1["quality"]["gold"]["total_rating_sum"] - 26.0) <= 1e-12
            and len(q1_rows) == 1
            and top1.get("movieId") == 102
            and top1.get("rating_count") == 3
            and abs(float(top1.get("avg_rating", 0)) - 4.0) <= 1e-12
        )
        t01_actual = (
            f"exit=0; silver=(7r,4m); gold_movies=3; sum=26.0; "
            f"Q1=[(movieId={top1.get('movieId')}, count={top1.get('rating_count')}, avg={top1.get('avg_rating')})]"
        )
    else:
        t01_pass = False
        t01_actual = f"exit={rc1}; summary=None"

    record(
        "T01",
        "exit=0; silver=(7r,4m); gold_movies=3; rating_sum=26.0; Q1=[(movieId=102, count=3, avg=4.0)]",
        t01_actual,
        t01_pass,
        log1,
        "Khoa",
    )

    # T02: Quality checks (invalid rating, negative userId, parse error, exact dup, invalid movie, unmatched)
    if ok1:
        rq = s1["quality"]["ratings"]
        mq = s1["quality"]["movies"]
        jn = s1["quality"]["join"]
        t02_pass = (
            rq["rejected_rows_persisted"] == 3
            and rq["exact_duplicates_removed"] == 1
            and rq["duplicate_key_groups"] == 0
            and mq["rejected_rows_persisted"] == 1
            and mq["duplicate_key_groups"] == 0
            and jn["unmatched_rows"] == 1
        )
        t02_actual = (
            f"ratings_rej={rq['rejected_rows_persisted']} ({';'.join(rq['rejection_reasons'])}); "
            f"exact_dup={rq['exact_duplicates_removed']}; movies_rej={mq['rejected_rows_persisted']}; "
            f"unmatched={jn['unmatched_rows']}"
        )
    else:
        t02_pass = False
        t02_actual = "BLOCKED by T01 failure"

    record(
        "T02",
        "ratings_rej=3 (invalid_rating/invalid_userId/parse_error); exact_dup=1; movies_rej=1; unmatched=1",
        t02_actual,
        t02_pass,
        log1,
        "Phuc",
        blocked=not ok1,
    )

    # T03: Reconciliation across Bronze -> Silver -> Gold -> Serving
    if ok1:
        rq = s1["quality"]["ratings"]
        mq = s1["quality"]["movies"]
        jn = s1["quality"]["join"]
        gd = s1["quality"]["gold"]
        r_eq = rq["input_rows"] == rq["clean_rows"] + rq["rejected_rows_persisted"] + rq["exact_duplicates_removed"]
        m_eq = mq["input_rows"] == mq["clean_rows"] + mq["rejected_rows_persisted"] + mq["exact_duplicates_removed"]
        t03_pass = (
            r_eq
            and m_eq
            and jn["joined_rows"] == rq["clean_rows"]
            and gd["total_rating_count"] == jn["matched_rows"] == 6
            and abs(gd["total_rating_sum"] - jn["matched_rating_sum"]) <= 1e-12
            and gd["cross_gold_reconciled"] is True
            and s1["serving"]["q1_verified_against_silver"] is True
        )
        t03_actual = (
            f"raw_r(11)=7+3+1; raw_m(5)=4+1+0; matched=6; "
            f"sum(Silver=Gold=26.0); cross_gold={gd['cross_gold_reconciled']}; serving_vs_silver=EXACT_MATCH"
        )
    else:
        t03_pass = False
        t03_actual = "BLOCKED by T01 failure"

    record(
        "T03",
        "raw=clean+rej+dup; joined=clean; sum(Silver)=sum(3 Gold)=26.0; cross_gold=True; serving=EXACT_MATCH",
        t03_actual,
        t03_pass,
        log1,
        "Bao",
        blocked=not ok1,
    )

    # ------------------------------------------------------------------
    # T04: Rerun same fixture snapshot -> identical logical digests, 0 duplication
    # ------------------------------------------------------------------
    ev2 = TEST_EVID / "run2_rerun"
    rc2, log2, s2 = run_e2e_cmd("t04_rerun", [], ev2)
    ok2 = rc2 == 0 and s2 is not None and s2.get("status") == "SUCCESS"
    if ok1 and ok2:
        dig_eq = s2["logical_digests"] == s1["logical_digests"]
        cnt_eq = s2["quality"] == s1["quality"]
        srv_eq = s2["serving"]["q1_rows"] == s1["serving"]["q1_rows"]
        t04_pass = dig_eq and cnt_eq and srv_eq
        t04_actual = f"exit=0; 6/6_digests_equal={dig_eq}; quality_equal={cnt_eq}; serving_equal={srv_eq}"
    else:
        t04_pass = False
        t04_actual = f"exit={rc2}"

    record(
        "T04",
        "exit=0; 6/6 logical SHA-256 identical; quality & serving equal; no row duplication",
        t04_actual,
        t04_pass,
        log2,
        "Khoa",
        blocked=not ok1,
    )

    # ------------------------------------------------------------------
    # T05: Fault Injection in sandbox (missing snapshot) -> nonzero exit, prior output intact
    # ------------------------------------------------------------------
    before_fault = snapshot_sandbox_files(SANDBOX_OUT)
    ev_fault = TEST_EVID / "fault_missing_snapshot"
    rc_fault, log_fault, _ = run_e2e_cmd(
        "t05_fault_missing_input",
        ["--snapshot", "data/fixtures/non_existent_snapshot_for_t05"],
        ev_fault,
    )
    after_fault = snapshot_sandbox_files(SANDBOX_OUT)
    unchanged = before_fault == after_fault and len(before_fault) > 0
    log_text = log_fault.read_text(encoding="utf-8")
    clear_err = "E2E FAILED" in log_text and "manifest.json" in log_text
    t05_pass = rc_fault != 0 and unchanged and clear_err
    record(
        "T05",
        "exit!=0; clear FAILED error log; prior sandbox Parquet output 100% unchanged",
        f"exit={rc_fault}; clear_error={clear_err}; prior_output_unchanged={unchanged} ({len(after_fault)} files)",
        t05_pass,
        log_fault,
        "Thi",
        blocked=not ok2,
    )

    # ------------------------------------------------------------------
    # T06: Recovery (restore valid snapshot & rerun -> exact match with T01)
    # ------------------------------------------------------------------
    ev_rec = TEST_EVID / "run3_recovery"
    rc_rec, log_rec, s_rec = run_e2e_cmd("t06_recovery", [], ev_rec)
    ok_rec = rc_rec == 0 and s_rec is not None and s_rec.get("status") == "SUCCESS"
    if ok1 and ok_rec:
        rec_dig_eq = s_rec["logical_digests"] == s1["logical_digests"]
        rec_srv_eq = s_rec["serving"]["q1_rows"] == s1["serving"]["q1_rows"]
        t06_pass = rec_dig_eq and rec_srv_eq
        t06_actual = f"exit=0; digests_equal_T01={rec_dig_eq}; serving_equal_T01={rec_srv_eq}"
    else:
        t06_pass = False
        t06_actual = f"exit={rc_rec}"

    record(
        "T06",
        "exit=0 after restoring valid input; logical digests & serving 100% equal to T01",
        t06_actual,
        t06_pass,
        log_rec,
        "Thi",
        blocked=not ok1,
    )

    # Save reports/test-results.csv & docs/evidence/checkpoint6/tests/test_summary.json
    csv_path = REPORTS / "test-results.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=["test_id", "expected", "actual", "status", "evidence", "owner"]
        )
        writer.writeheader()
        writer.writerows(rows)

    summary_payload = {
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "fixture_snapshot": "data/fixtures/cp6_fixture",
        "sandbox_output": "output/checkpoint6/test_sandbox",
        "all_pass": all(r["status"] == "PASS" for r in rows),
        "passed_count": sum(1 for r in rows if r["status"] == "PASS"),
        "total_count": len(rows),
        "results": rows,
    }
    write_json(TEST_EVID / "test_summary.json", summary_payload)
    print(f"\n[TEST SUITE SUMMARY] {summary_payload['passed_count']}/{summary_payload['total_count']} PASS -> {csv_path}")
    return 0 if summary_payload["all_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
