"""
run_flink_job.py — submit job Flink (flink_stream.py) vào cluster, tham số lấy từ generator/config.yaml.

Image Flink không có PyYAML, nên script này chạy ở HOST: đọc mục `streaming:` trong config.yaml rồi
truyền xuống job qua tham số dòng lệnh của `flink run`. Nhờ vậy config chỉ khai báo ở MỘT chỗ.

Chạy (từ project root):
  uv run python processing/flink/run_flink_job.py --mode optimized              # submit job (detached)
  uv run python processing/flink/run_flink_job.py --mode optimized --startup latest-offset   # chỉ event mới
  uv run python processing/flink/run_flink_job.py --mode baseline --explain     # chỉ in execution plan
  uv run python processing/flink/run_flink_job.py --dedup off                    # không dedup (so sánh)
  uv run python processing/flink/run_flink_job.py --mode optimized --topic toeic.events.burst --group-id g1
"""

import argparse
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
STREAM = yaml.safe_load(open(ROOT / "generator" / "config.yaml", encoding="utf-8"))["streaming"]
JOBMANAGER = "toeic-flink-jobmanager"
JOB_PATH = "/opt/flink/jobs/flink_stream.py"


def job_args(mode: str, topic: str, group_id: str, bounded: bool = False,
             startup: str = "earliest-offset", dedup: str = "on") -> list[str]:
    """Dựng danh sách tham số cho flink_stream.py từ config.yaml."""
    args = [
        "--mode", mode,
        "--bootstrap", STREAM["flink_bootstrap"],
        "--topic", topic,
        "--group-id", group_id,
        "--startup", startup,
        "--window-sec", str(STREAM["window_sec"]),
        "--watermark-sec", str(STREAM["watermark_delay_sec"]),
        "--burst-eps", str(STREAM["burst_factor"] * STREAM["normal_eps"]),
        "--dedup", dedup,
        "--dedup-ttl-sec", str(STREAM["dedup_ttl_sec"]),
    ]
    return args + (["--bounded"] if bounded else [])


def submit(mode: str, topic: str, group_id: str, bounded: bool = False,
           startup: str = "earliest-offset", dedup: str = "on") -> str:
    """Submit job detached vào cluster, trả về JobID do `flink run` in ra."""
    cmd = ["docker", "exec", JOBMANAGER, "flink", "run", "-d", "-py", JOB_PATH,
           *job_args(mode, topic, group_id, bounded, startup, dedup)]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    job_id = next((line.split()[-1] for line in out.splitlines() if "JobID" in line), "")
    if not job_id:
        raise RuntimeError(f"Không lấy được JobID từ output:\n{out}")
    return job_id


def explain(mode: str, topic: str, dedup: str = "on") -> str:
    """In execution plan (không submit job) bằng PyFlink local trong container jobmanager."""
    cmd = ["docker", "exec", JOBMANAGER, "python", JOB_PATH, *job_args(mode, topic, "explain", dedup=dedup), "--explain"]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout


def main() -> None:
    """CLI: submit job hoặc in execution plan."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["baseline", "optimized"], default="optimized")
    ap.add_argument("--topic", default=STREAM["topic"])
    ap.add_argument("--group-id", default="flink-toeic")
    ap.add_argument("--startup", choices=["earliest-offset", "latest-offset"], default="earliest-offset",
                    help="latest-offset: chỉ xử lý event mới (bỏ qua dữ liệu cũ trong topic)")
    ap.add_argument("--dedup", choices=["on", "off"], default="on",
                    help="off: không bỏ event trùng (để so sánh)")
    ap.add_argument("--bounded", action="store_true", help="đọc tới offset cuối rồi dừng")
    ap.add_argument("--explain", action="store_true")
    args = ap.parse_args()
    if args.explain:
        print(explain(args.mode, args.topic, args.dedup))
    else:
        job_id = submit(args.mode, args.topic, args.group_id, bounded=args.bounded,
                        startup=args.startup, dedup=args.dedup)
        print(f"Submitted {args.mode}: JobID {job_id}")


if __name__ == "__main__":
    main()
