"""Checkpoint 4: repeat the existing pipeline and preserve real execution evidence.

No third-party dependency beyond the existing pipeline's PySpark installation.
Supported experiments: shuffle partitions, or a verified distinct-to-count rewrite.
"""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone


UNIQUE_USER_CHANGES = (
    ('F.countDistinct("userId").alias("user_count")', 'F.count("*").alias("user_count")'),
    ('user_count=countDistinct(userId).',
     'user_count=count(*) (uniqueness(userId,movieId) đã được kiểm tra).'),
)


def verify_unique_user_change(root, reference):
    """Reversing ONLY the approved rewrite must recover exact baseline bytes."""
    source = (root / "src" / "pipeline.py").read_bytes()
    restored = source
    for old, new in UNIQUE_USER_CHANGES:
        old, new = old.encode("utf-8"), new.encode("utf-8")
        if restored.count(new) != 1:
            raise ValueError("Pipeline does not contain exactly the approved E01 changes")
        restored = restored.replace(new, old, 1)
    if hashlib.sha256(restored).hexdigest() != reference["controls"]["code_sha256"]["pipeline.py"]:
        raise ValueError("Pipeline has changes beyond E01, or line endings differ from baseline")
    quality = (root / "src" / "quality_report.py").read_bytes()
    if hashlib.sha256(quality).hexdigest() != reference["controls"]["code_sha256"]["quality_report.py"]:
        raise ValueError("quality_report.py changed relative to baseline")
    return hashlib.sha256(source).hexdigest()


def compare_controls(reference, current, experiment, approved_hash=None):
    before, after = json.loads(json.dumps(reference)), json.loads(json.dumps(current))
    if experiment == "unique-user-count":
        if after["code_sha256"]["pipeline.py"] != approved_hash:
            return False
        # The only permitted source change was verified by reconstructing baseline.
        after["code_sha256"]["pipeline.py"] = before["code_sha256"]["pipeline.py"]
    else:
        before["environment"].pop("shuffle_partitions")
        after["environment"].pop("shuffle_partitions")
    return before == after


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def write_csv(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def git(root, *args):
    result = subprocess.run(["git", *args], cwd=root, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result.stdout.strip()


def event_metrics(directory, target):
    """Successful task ATTEMPTS; stage wall times are not additive critical paths."""
    stages, properties, stage_queries, queries = {}, {}, {}, {}
    for path in sorted(directory.iterdir()):
        if not path.is_file() or path.name.startswith("."):
            continue
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                event = json.loads(line)
                kind = event.get("Event")
                if kind == "SparkListenerEnvironmentUpdate":
                    properties = event.get("Spark Properties", {})
                if kind == "SparkListenerJobStart":
                    execution = event.get("Properties", {}).get("spark.sql.execution.id")
                    if execution is not None:
                        for sid in event.get("Stage IDs", []):
                            stage_queries.setdefault(sid, set()).add(str(execution))
                if kind and kind.endswith(("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate")):
                    entry = queries.setdefault(str(event["executionId"]), {})
                    for field in ("description", "details", "physicalPlanDescription"):
                        if field in event:
                            entry[field] = event[field]
                if kind not in ("SparkListenerStageCompleted", "SparkListenerTaskEnd"):
                    continue
                info = event.get("Stage Info", {})
                sid = info.get("Stage ID", event.get("Stage ID"))
                attempt = info.get("Stage Attempt ID", event.get("Stage Attempt ID", 0))
                row = stages.setdefault((sid, attempt), {
                    "stage_id": sid, "attempt": attempt, "name": "",
                    "stage_wall_ms": None, "failure_reason": "", "durations": [],
                    "executor_run_ms": 0, "shuffle_read_bytes": 0,
                    "shuffle_write_bytes": 0, "memory_spill_bytes": 0,
                    "disk_spill_bytes": 0,
                })
                if kind == "SparkListenerStageCompleted":
                    row["name"] = info.get("Stage Name", "")
                    row["failure_reason"] = info.get("Failure Reason", "")
                    if info.get("Submission Time") is not None and info.get("Completion Time") is not None:
                        row["stage_wall_ms"] = info["Completion Time"] - info["Submission Time"]
                    continue
                if event.get("Task End Reason", {}).get("Reason") != "Success":
                    continue
                task, metrics = event["Task Info"], event.get("Task Metrics", {})
                row["durations"].append(task["Finish Time"] - task["Launch Time"])
                row["executor_run_ms"] += metrics.get("Executor Run Time", 0)
                read = metrics.get("Shuffle Read Metrics", {})
                row["shuffle_read_bytes"] += read.get("Local Bytes Read", 0) + read.get("Remote Bytes Read", 0)
                row["shuffle_write_bytes"] += metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                row["memory_spill_bytes"] += metrics.get("Memory Bytes Spilled", 0)
                row["disk_spill_bytes"] += metrics.get("Disk Bytes Spilled", 0)
    if not stages or not properties:
        raise RuntimeError("No stage/config evidence in Spark event log; do not claim a valid benchmark.")
    rows = []
    for row in stages.values():
        durations = row.pop("durations")
        row.update(successful_task_attempts=len(durations),
                   task_median_ms=statistics.median(durations) if durations else 0,
                   task_max_ms=max(durations, default=0),
                   sql_execution_ids=";".join(sorted(stage_queries.get(row["stage_id"], set()))))
        rows.append(row)
    rows.sort(key=lambda r: r["executor_run_ms"], reverse=True)
    write_csv(target / "stages.csv", rows)
    dump(target / "spark-properties.json", properties)
    dump(target / "sql-executions.json", queries)
    return {key: sum(row[key] for row in rows) for key in (
        "shuffle_read_bytes", "shuffle_write_bytes", "memory_spill_bytes", "disk_spill_bytes")}


def signature(summary, evidence):
    schema = (evidence / "schemas.txt").read_text(encoding="utf-8").replace("\r\n", "\n")
    return {
        "quality": {key: summary[key] for key in ("ratings", "movies")},
        "join": summary["join"], "aggregation": summary["aggregation"],
        "schema_sha256": hashlib.sha256(schema.encode()).hexdigest(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--label", choices=["baseline", "after"], default="baseline")
    parser.add_argument("--experiment", choices=["shuffle", "unique-user-count"], default="shuffle")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--warmup-runs", type=int, default=1)
    parser.add_argument("--shuffle-partitions", type=int, default=200)
    parser.add_argument("--reference", type=Path, help="Baseline batch directory containing batch.json")
    parser.add_argument("--cache-note", required=True, help="Describe machine load and OS cache policy")
    parser.add_argument("--demo", action="store_true", help="Small-data verification only")
    args = parser.parse_args()
    if args.runs < 3 or args.warmup_runs < 0 or args.shuffle_partitions < 1:
        parser.error("Need >=3 measured runs, >=0 warmups, positive partition count")
    if args.label == "after" and args.reference is None:
        parser.error("--label after requires --reference to a completed baseline batch")
    inherited = os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell").strip()
    if inherited != "pyspark-shell":
        parser.error("Existing PYSPARK_SUBMIT_ARGS detected. Review it before combining benchmark configs: " + inherited)
    root = Path(__file__).resolve().parents[1]
    snapshot = (root / args.snapshot).resolve()
    if not (snapshot / "manifest.json").is_file():
        parser.error("Snapshot must contain manifest.json: " + str(snapshot))
    ref = load(args.reference / "batch.json") if args.reference else None
    if ref and (ref.get("status") != "success" or ref.get("label") != "baseline"):
        parser.error("Reference must be a successful baseline batch")
    if ref and (ref.get("warmup_runs") != args.warmup_runs or ref.get("demo") != args.demo):
        parser.error("Before/after must use the same warm-up policy and FULL/DEMO scope")
    approved_hash = None
    if args.experiment == "unique-user-count":
        if args.label != "after" or ref is None:
            parser.error("unique-user-count requires --label after and --reference")
        if args.shuffle_partitions != ref["shuffle_partitions"]:
            parser.error("E01 must preserve the baseline shuffle partition setting")
        try:
            approved_hash = verify_unique_user_change(root, ref)
        except ValueError as error:
            parser.error(str(error))
    batch_id = args.label + "_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    if args.demo:
        batch_id = "demo_" + batch_id
    target = root / "docs" / "evidence" / "checkpoint4" / batch_id
    target.mkdir(parents=True)
    folder = ("demo_" if args.demo else "") + snapshot.name
    cp3 = root / "docs" / "evidence" / "checkpoint3" / folder
    if cp3.exists():
        shutil.copytree(cp3, target / "checkpoint3_before_measurement")
    report = root / "reports" / ("checkpoint3_demo.md" if args.demo else "checkpoint3.md")
    if report.exists():
        shutil.copy2(report, target / "checkpoint3_before_measurement.md")
    batch = {"status": "running", "label": args.label, "demo": args.demo,
             "experiment": args.experiment, "approved_pipeline_sha256": approved_hash,
             "git_commit": git(root, "rev-parse", "HEAD"),
             "git_status": git(root, "status", "--short", "--untracked-files=no"),
             "cache_note": args.cache_note, "warmup_runs": args.warmup_runs,
             "shuffle_partitions": args.shuffle_partitions, "reference": str(args.reference),
             "timing_scope": "pipeline runtime_seconds; excludes spark.stop; event logging enabled in both arms",
             "runs": []}
    dump(target / "batch.json", batch)
    try:
        expected = None
        for index in range(args.warmup_runs + args.runs):
            warmup = index < args.warmup_runs
            number = index + 1 if warmup else index - args.warmup_runs + 1
            run_name = ("warmup" if warmup else "run") + f"_{number:02d}"
            saved = target / run_name
            saved.mkdir()
            event_dir = root / "logs" / "checkpoint4" / batch_id / run_name
            event_dir.mkdir(parents=True)
            conf = {
                "spark.eventLog.enabled": "true", "spark.eventLog.dir": event_dir.as_uri(),
                "spark.eventLog.compress": "false", "spark.eventLog.rolling.enabled": "false",
                "spark.sql.shuffle.partitions": str(args.shuffle_partitions),
            }
            tokens = [item for key, value in conf.items() for item in ("--conf", key + "=" + value)]
            env = dict(os.environ, PYSPARK_SUBMIT_ARGS=shlex.join(tokens + ["pyspark-shell"]),
                       PYSPARK_PYTHON=sys.executable, PYTHONIOENCODING="utf-8")
            cmd = [sys.executable, str(root / "src" / "pipeline.py"), "--snapshot", str(snapshot),
                   "--master", "local[2]", "--min-ratings", "50"]
            if args.demo:
                cmd.append("--demo")
            dump(saved / "invocation.json", {"argv": cmd, "spark_conf": conf})
            print(f"[{run_name}] starting; console: {saved / 'console.log'}", flush=True)
            started = time.perf_counter()
            with (saved / "console.log").open("w", encoding="utf-8") as console:
                result = subprocess.run(cmd, cwd=root, env=env, stdout=console, stderr=subprocess.STDOUT)
            wall = round(time.perf_counter() - started, 3)
            if cp3.exists():
                shutil.copytree(cp3, saved / "pipeline_evidence")
            if result.returncode:
                raise RuntimeError(f"Pipeline exit={result.returncode}; inspect {saved / 'console.log'}")
            evidence = saved / "pipeline_evidence"
            summary = load(evidence / "summary.json")
            if summary.get("status") != "success":
                raise RuntimeError("Pipeline summary did not report success")
            correctness = signature(summary, evidence)
            controls = {key: summary[key] for key in ("inputs", "parameters", "code_sha256", "environment")}
            resource_properties = event_metrics(event_dir, saved)
            properties = load(saved / "spark-properties.json")
            controls["resources"] = {key: properties.get(key) for key in (
                "spark.driver.memory", "spark.executor.memory", "spark.executor.cores",
                "spark.cores.max", "spark.default.parallelism", "spark.task.cpus",
                "spark.memory.fraction", "spark.memory.storageFraction")}
            controls["python_executable"] = sys.executable
            if str(summary["environment"]["shuffle_partitions"]) != str(args.shuffle_partitions):
                raise RuntimeError("Requested partition setting did not reach Spark")
            current = {"controls": controls, "correctness": correctness}
            if expected is not None and current != expected:
                raise RuntimeError("Input/code/environment/output changed within this batch")
            expected = current
            if ref:
                assertions = {"same_controls_except_declared_change": compare_controls(
                                  ref["controls"], controls, args.experiment, approved_hash),
                              **{key: ref["correctness"][key] == value for key, value in correctness.items()}}
                dump(saved / "assertions.json", assertions)
                if not all(assertions.values()):
                    raise RuntimeError("Before/after controls or correctness failed; inspect assertions.json")
            record = {"batch": batch_id, "label": args.label, "run": run_name,
                      "warmup": warmup, "runtime_seconds": summary["runtime_seconds"],
                      "process_wall_seconds": wall, "shuffle_partitions": args.shuffle_partitions,
                      "git_commit": batch["git_commit"], **resource_properties}
            batch["runs"].append(record)
            batch.update(controls=controls, correctness=correctness)
            dump(target / "batch.json", batch)
            print(f"[{run_name}] SUCCESS pipeline={summary['runtime_seconds']}s; metrics saved", flush=True)
        measured = [row for row in batch["runs"] if not row["warmup"]]
        times = [row["runtime_seconds"] for row in measured]
        batch.update(status="success", runtime_median_seconds=statistics.median(times),
                     runtime_min_seconds=min(times), runtime_max_seconds=max(times))
        if ref:
            before = ref["runtime_median_seconds"]
            batch.update(runtime_reduction_pct=100 * (before - statistics.median(times)) / before,
                         speedup_factor=before / statistics.median(times))
        dump(target / "batch.json", batch)
        write_csv(target / "benchmark.csv", batch["runs"])
        reports = root / "reports"
        reports.mkdir(exist_ok=True)
        global_csv = reports / ("benchmark-demo.csv" if args.demo else "benchmark.csv")
        with global_csv.open("a", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(batch["runs"][0]))
            if stream.tell() == 0:
                writer.writeheader()
            writer.writerows(batch["runs"])
        role = "before" if args.label == "baseline" else "after"
        plans = []
        for name in ("explain_join.txt", "explain_aggregation.txt"):
            plans.append(name + "\n" + (saved / "pipeline_evidence" / name).read_text(encoding="utf-8"))
        (reports / (("demo-" if args.demo else "") + f"explain-{role}.txt")).write_text("\n".join(plans), encoding="utf-8")
        print(f"BATCH SUCCESS median={batch['runtime_median_seconds']}s", flush=True)
        print(f"EVIDENCE={target}", flush=True)
    except Exception as error:
        batch.update(status="failed", error=str(error))
        dump(target / "batch.json", batch)
        raise


if __name__ == "__main__":
    main()
