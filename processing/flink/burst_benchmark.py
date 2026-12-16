"""
burst_benchmark.py — đo khả năng chịu BURST của flink_stream.py: baseline vs optimized trên CÙNG 1 backlog.

Kịch bản "backlog spike" (mô phỏng burst cực đại, lặp lại được):
  1. Tạo topic riêng `toeic.events.burst` (3 partition) và bắn dồn streaming.backlog_events event
     bằng `stream_generator.py --mode backlog` (chỉ làm 1 lần; dùng lại cho mọi lần đo).
  2. Với từng mode: submit job ở chế độ --bounded (đọc từ offset đầu tới offset cuối rồi dừng) với
     group id mới -> job phải "nuốt" cả backlog một lúc, giống lúc burst dồn vào Kafka.
  3. Trong lúc chạy, poll Flink REST mỗi 0.5s: số record Source đã đọc, pendingRecords (lag Kafka),
     busyTimeMsPerSecond / backPressuredTimeMsPerSecond của từng vertex.
  4. Job FINISHED -> lấy duration (ms, do Flink ghi) + số record mỗi vertex, tính throughput.
  Mỗi mode chạy --runs lần, báo median.
Kết quả ghi vào docs/benchmarks/flink_burst.json (kèm time series).

Chạy (từ project root, cần stack docker đang chạy):
  uv run python processing/flink/burst_benchmark.py                  # đo baseline + optimized
  uv run python processing/flink/burst_benchmark.py --reset-topic    # tạo lại topic + backlog mới
"""

import argparse
import json
import statistics
import subprocess
import time
import urllib.request

from run_flink_job import ROOT, STREAM, submit

FLINK = "http://localhost:8082"
KAFKA = "toeic-kafka"
TOPIC = "toeic.events.burst"
OUT = ROOT / "docs" / "benchmarks" / "flink_burst.json"


def rest(path: str, method: str = "GET"):
    """Gọi Flink REST API, trả về JSON (hoặc None nếu body rỗng)."""
    req = urllib.request.Request(FLINK + path, method=method)
    with urllib.request.urlopen(req, timeout=10) as r:
        body = r.read()
    return json.loads(body) if body else None


def kafka(*args: str) -> str:
    """Chạy 1 công cụ CLI của Kafka trong container broker."""
    cmd = ["docker", "exec", KAFKA, *args, "--bootstrap-server", "localhost:9092"]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout


def topic_size() -> int:
    """Tổng số record trong topic (cộng end offset của mọi partition; topic mới nên start = 0)."""
    out = kafka("/opt/kafka/bin/kafka-get-offsets.sh", "--topic", TOPIC)
    return sum(int(line.rsplit(":", 1)[1]) for line in out.split() if line.startswith(TOPIC))


def prepare_backlog(reset: bool) -> int:
    """Đảm bảo topic benchmark có backlog; trả về tổng số record."""
    if reset:
        kafka("/opt/kafka/bin/kafka-topics.sh", "--delete", "--if-exists", "--topic", TOPIC)
        time.sleep(3)
    kafka("/opt/kafka/bin/kafka-topics.sh", "--create", "--if-not-exists", "--topic", TOPIC,
          "--partitions", "3", "--replication-factor", "1")
    if topic_size() == 0:
        subprocess.run(["uv", "run", "python", str(ROOT / "generator" / "stream_generator.py"),
                        "--mode", "backlog", "--topic", TOPIC], check=True)
    return topic_size()


def subtask_metric(job_id: str, vertex_id: str, metric: str, agg: str) -> float:
    """Lấy 1 metric gộp (sum/max) trên mọi subtask của vertex; 0 nếu chưa có."""
    try:
        res = rest(f"/jobs/{job_id}/vertices/{vertex_id}/subtasks/metrics?get={metric}&agg={agg}")
    except OSError:
        return 0.0
    return float(res[0].get(agg, 0)) if res else 0.0


def source_metric_names(job_id: str, vertex_id: str) -> dict:
    """Tên đầy đủ của metric thuộc operator Source (tên có kèm id operator, vd Source__events[1])."""
    try:
        ids = [m["id"] for m in rest(f"/jobs/{job_id}/vertices/{vertex_id}/subtasks/metrics")]
    except OSError:
        return {}
    pick = lambda suffix: next((i for i in ids if i.startswith("Source__") and i.endswith(suffix)), None)
    return {"out": pick(".numRecordsOut"), "pending": pick(".pendingRecords")}


def run_once(mode: str, total: int, timeout: float) -> dict:
    """Chạy 1 job bounded tới khi FINISHED; trả về duration do Flink ghi + time series metric."""
    # dedup off: benchmark đo riêng phần xử lý burst (kết quả trong docs đo trước khi có dedup)
    job_id = submit(mode, TOPIC, f"bench-{mode}-{time.time_ns()}", bounded=True, dedup="off")
    t0 = time.time()
    samples, names = [], {}
    while time.time() - t0 < timeout:
        job = rest(f"/jobs/{job_id}")
        if job["state"] in ("FINISHED", "FAILED", "CANCELED"):
            break
        if job["state"] == "RUNNING":
            if not names.get("out"):
                names = source_metric_names(job_id, job["vertices"][0]["id"])
            if names.get("out"):
                src = job["vertices"][0]["id"]
                samples.append({
                    "t": round(time.time() - t0, 2),
                    "consumed": int(subtask_metric(job_id, src, names["out"], "sum")),
                    "pending": int(subtask_metric(job_id, src, names["pending"], "sum")),
                    "busy_ms": {v["name"]: subtask_metric(job_id, v["id"], "busyTimeMsPerSecond", "max")
                                for v in job["vertices"]},
                    "backpressured_ms": {v["name"]: subtask_metric(job_id, v["id"],
                                                                    "backPressuredTimeMsPerSecond", "max")
                                         for v in job["vertices"]},
                })
        time.sleep(0.5)
    job = rest(f"/jobs/{job_id}")
    if job["state"] != "FINISHED":
        raise RuntimeError(f"Job {job_id} ({mode}) kết thúc với state {job['state']}")
    src_read = job["vertices"][0]["metrics"]["write-records"]     # record rời chuỗi Source (đã gộp cục bộ nếu có)
    duration_ms = job["duration"]
    return {
        "job_id": job_id,
        "duration_ms": duration_ms,
        "throughput_eps": round(total / (duration_ms / 1000)),
        "vertices": [{"name": v["name"], "parallelism": v["parallelism"], "duration_ms": v["duration"],
                      "read_records": v["metrics"]["read-records"],
                      "write_records": v["metrics"]["write-records"]} for v in job["vertices"]],
        "source_chain_write_records": src_read,
        "max_pending": max((s["pending"] for s in samples), default=None),
        "samples": samples,
    }


def main() -> None:
    """Chạy benchmark cho các mode, in bảng tóm tắt và ghi kết quả ra JSON."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--modes", default="baseline,optimized")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--reset-topic", action="store_true")
    ap.add_argument("--timeout", type=float, default=600)
    args = ap.parse_args()

    total = prepare_backlog(args.reset_topic)
    print(f">>> Backlog: {total:,} record trong topic {TOPIC} (3 partition)")
    results = []
    for mode in args.modes.split(","):
        runs = []
        for i in range(args.runs):
            r = run_once(mode, total, args.timeout)
            runs.append(r)
            print(f"  {mode} run {i + 1}: {r['duration_ms'] / 1000:.1f}s | {r['throughput_eps']:,} rec/s")
            time.sleep(3)
        med = statistics.median(r["duration_ms"] for r in runs)
        results.append({"mode": mode, "median_duration_ms": med,
                        "median_throughput_eps": round(total / (med / 1000)), "runs": runs})
        print(f">>> {mode}: median {med / 1000:.1f}s ({round(total / (med / 1000)):,} rec/s)")
        for v in runs[0]["vertices"]:
            print(f"      p={v['parallelism']} read={v['read_records']:>9,} write={v['write_records']:>9,} | {v['name']}")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"topic": TOPIC, "records": total, "config": STREAM, "results": results},
                              indent=1, ensure_ascii=False))
    print(f">>> Đã ghi {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
