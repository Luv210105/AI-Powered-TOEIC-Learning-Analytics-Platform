"""
stream_generator.py — Section 01 (streaming): bắn event TOEIC vào Kafka topic `toeic.events`.

Mỗi event có 2 mốc thời gian: event_timestamp (lúc sự kiện xảy ra) vs created_ts (lúc bản ghi
được tạo/gửi). CỐ TÌNH cài 3 lỗi streaming:
  - Burst        : mode `realtime` xen kẽ khung tốc độ cao (burst_eps) theo chu kỳ; mode `backlog`
                   bắn dồn N event không nghỉ (spike cực đại, dùng cho benchmark Flink).
  - Late arrival : ~late_arrival_rate event có event_timestamp SỚM hơn created_ts -> out-of-order/late.
  - Duplicate    : ~duplicate_rate event gửi lại với cùng event_id.

MỌI tham số lấy từ mục `streaming:` trong generator/config.yaml (không hardcode trong code).
CLI chỉ chọn mode / số event / topic (để chạy demo hoặc benchmark):
  uv run python generator/stream_generator.py --events 5000                    # realtime
  uv run python generator/stream_generator.py --duration-sec 360               # realtime 6 phút
  uv run python generator/stream_generator.py --mode backlog --topic toeic.events.burst
Biến môi trường KAFKA_BOOTSTRAP (nếu có) ghi đè streaming.bootstrap_servers.
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
from confluent_kafka import Producer

CONFIG = yaml.safe_load(open(Path(__file__).parent / "config.yaml", encoding="utf-8"))
STREAM = CONFIG["streaming"]

EVENT_TYPES = ["login", "lesson_opened", "lesson_completed", "question_answered",
               "flashcard_reviewed", "audio_replay", "mock_test_started", "mock_test_submitted"]


def make_event(rng: random.Random) -> dict:
    """Sinh 1 event; ~late_arrival_rate event có event_timestamp sớm hơn (late/out-of-order)."""
    # naive UTC, độ chính xác mili-giây -> ISO-8601 sạch cho Flink TIMESTAMP(3)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    if rng.random() < STREAM["late_arrival_rate"]:
        lo, hi = STREAM["late_delay_sec"]
        event_ts = now - timedelta(seconds=rng.randint(lo, hi))     # xảy ra sớm, tới muộn
    else:
        event_ts = now

    etype = rng.choice(EVENT_TYPES)
    ev = {
        "event_id": str(uuid.uuid4()),
        "event_type": etype,
        "event_timestamp": event_ts.isoformat(timespec="milliseconds"),
        "created_ts": now.isoformat(timespec="milliseconds"),
        "user_id": rng.randint(1, CONFIG["n_users"]),
        "session_id": f"s{rng.randint(1, CONFIG['n_users'] * 3)}",
        "device_type": rng.choice(["android", "ios", "web"]),
    }
    if etype == "question_answered":
        ev["question_id"] = rng.randint(1, CONFIG["n_questions"])
        ev["part"] = rng.randint(1, 7)
        ev["is_correct"] = rng.random() < 0.5
        ev["time_spent_sec"] = rng.randint(5, 120)
    if etype in ("mock_test_started", "mock_test_submitted"):
        ev["test_id"] = rng.randint(1, CONFIG["n_mock_tests"])
    return ev


def in_burst_window(now_sec: float) -> bool:
    """True nếu thời điểm hiện tại rơi vào khung burst (burst_duration_sec đầu mỗi burst_period_sec)."""
    return now_sec % STREAM["burst_period_sec"] < STREAM["burst_duration_sec"]


def produce(producer: Producer, topic: str, ev: dict) -> None:
    """Gửi 1 event; nếu hàng đợi local của producer đầy (mode backlog) thì chờ giải phóng rồi gửi lại."""
    while True:
        try:
            producer.produce(topic, key=str(ev["user_id"]), value=json.dumps(ev))
            return
        except BufferError:
            producer.poll(0.1)


def main() -> None:
    """Bắn event vào Kafka (realtime: có khung burst; backlog: dồn không nghỉ), kèm late + duplicate."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["realtime", "backlog"], default="realtime")
    ap.add_argument("--events", type=int, default=None,
                    help="tổng số event (mặc định: 5000 cho realtime, streaming.backlog_events cho backlog)")
    ap.add_argument("--topic", default=STREAM["topic"])
    ap.add_argument("--duration-sec", type=float, default=None,
                    help="dừng sau N giây (realtime), bỏ qua --events")
    args = ap.parse_args()
    total = args.events or (STREAM["backlog_events"] if args.mode == "backlog" else 5000)
    if args.duration_sec:
        total = float("inf")

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", STREAM["bootstrap_servers"])
    rng = random.Random(CONFIG["random_seed"])
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50})
    recent: list[dict] = []   # buffer để tạo duplicate
    sent = 0
    t0 = time.time()

    target = f"{args.duration_sec:.0f}s" if args.duration_sec else f"{total:,} event"
    print(f">>> [{args.mode}] bắn {target} vào {args.topic} @ {bootstrap} "
          f"(normal {STREAM['normal_eps']} eps / burst {STREAM['burst_eps']} eps)")
    while sent < total and not (args.duration_sec and time.time() - t0 >= args.duration_sec):
        burst = in_burst_window(time.time())

        ev = make_event(rng)
        produce(producer, args.topic, ev)
        recent.append(ev)
        recent = recent[-STREAM["duplicate_lookback"]:]
        sent += 1

        # duplicate: gửi lại 1 event gần đây với cùng event_id
        if rng.random() < STREAM["duplicate_rate"] and recent:
            produce(producer, args.topic, rng.choice(recent))
            sent += 1

        if sent % 500 == 0:
            producer.poll(0)
        if sent % (50000 if args.mode == "backlog" else 500) == 0:
            tag = "  [BURST]" if (burst and args.mode == "realtime") else ""
            print(f"  đã bắn {sent:,} event{tag}")

        if args.mode == "realtime":
            time.sleep(1.0 / (STREAM["burst_eps"] if burst else STREAM["normal_eps"]))

    producer.flush()
    dt = time.time() - t0
    print(f">>> XONG: {sent:,} event trong {dt:.1f}s (~{sent / dt:,.0f} eps); "
          f"late ~{STREAM['late_arrival_rate']:.0%}, duplicate ~{STREAM['duplicate_rate']:.1%}.")


if __name__ == "__main__":
    main()
