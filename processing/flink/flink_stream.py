"""
flink_stream.py — Phase 7.3: Flink job xử lý streaming từ Kafka topic toeic.events.

Xử lý lỗi streaming:
  - Late / out-of-order : dùng EVENT-TIME + WATERMARK (event_timestamp - watermark_delay). Event tới
                          muộn quá watermark bị coi là late (Flink UI: numLateRecordsDropped).
  - Duplicate           : trong mỗi window, so COUNT(*) với COUNT(DISTINCT event_id) -> số trùng.
  - Burst               : 2 chế độ chạy để so sánh trên CÙNG 1 backlog (xem burst_benchmark.py):
      * baseline  : parallelism 2 (< 3 partition Kafka), aggregation 1 pha. Khi burst, toàn bộ event
                    của 1 window dồn về 1 subtask duy nhất (GROUP BY chỉ theo window) và COUNT DISTINCT
                    phải giữ mọi event_id trong state của subtask đó -> nút cổ chai, backpressure.
      * optimized : parallelism 3 (= số partition, mỗi subtask đọc đúng 1 partition)
                    + local-global (TWO_PHASE): gộp cục bộ ở từng subtask trước khi shuffle
                    + split distinct: chia COUNT DISTINCT theo bucket hash(event_id) để nhiều subtask cùng làm
                    + source idle-timeout: partition rảnh sau burst không làm kẹt watermark.
                    Kafka đóng vai bộ đệm bền: burst dồn ở Kafka, Flink kéo theo sức (backpressure),
                    không mất dữ liệu.
    Cờ f_burst_flag (events_per_sec > burst_factor x normal_eps) chỉ để GIÁM SÁT / làm feature,
    không phải cơ chế xử lý.

WINDOWING: TUMBLE trên event-time, tính f_correct_rate (tỷ lệ trả lời đúng). Kết quả in ra print sink.

Tham số truyền qua dòng lệnh (lấy từ generator/config.yaml bởi run_flink_job.py):
  uv run python processing/flink/run_flink_job.py --mode optimized
  uv run python processing/flink/run_flink_job.py --mode optimized --explain   # in execution plan
Xem: Flink UI http://localhost:8082
"""

import argparse

from pyflink.table import EnvironmentSettings, TableEnvironment


def parse_args() -> argparse.Namespace:
    """Đọc tham số job (do run_flink_job.py truyền vào từ config.yaml)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["baseline", "optimized"], default="optimized")
    ap.add_argument("--bootstrap", default="kafka:29092")
    ap.add_argument("--topic", default="toeic.events")
    ap.add_argument("--group-id", default="flink-toeic")
    ap.add_argument("--startup", choices=["earliest-offset", "latest-offset"], default="earliest-offset")
    ap.add_argument("--window-sec", type=int, default=30)
    ap.add_argument("--watermark-sec", type=int, default=5)
    ap.add_argument("--burst-eps", type=float, default=120.0,
                    help="ngưỡng events/giây để gắn cờ burst (= burst_factor x normal_eps)")
    ap.add_argument("--bounded", action="store_true",
                    help="đọc tới offset cuối hiện tại rồi dừng (benchmark: job FINISHED, đo được thời gian chính xác)")
    ap.add_argument("--explain", action="store_true", help="chỉ in execution plan, không chạy job")
    return ap.parse_args()


def configure(t_env: TableEnvironment, mode: str) -> None:
    """Đặt cấu hình runtime theo chế độ baseline / optimized."""
    cfg = t_env.get_config()
    if mode == "baseline":
        cfg.set("parallelism.default", "2")
        cfg.set("table.optimizer.agg-phase-strategy", "ONE_PHASE")
        return
    cfg.set("parallelism.default", "3")                          # = số partition của topic
    cfg.set("table.exec.source.idle-timeout", "10 s")
    cfg.set("table.optimizer.agg-phase-strategy", "TWO_PHASE")   # local-global aggregation
    cfg.set("table.optimizer.distinct-agg.split.enabled", "true")
    cfg.set("table.optimizer.distinct-agg.split.bucket-num", "64")


def main() -> None:
    """Dựng pipeline Kafka -> window aggregation -> print."""
    args = parse_args()
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    configure(t_env, args.mode)

    # --- Source: Kafka + event-time + watermark ---
    bounded = ",\n            'scan.bounded.mode' = 'latest-offset'" if args.bounded else ""
    t_env.execute_sql(f"""
        CREATE TABLE events (
            event_id STRING,
            event_type STRING,
            event_timestamp TIMESTAMP(3),
            created_ts TIMESTAMP(3),
            user_id INT,
            question_id INT,
            part INT,
            is_correct BOOLEAN,
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '{args.watermark_sec}' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{args.topic}',
            'properties.bootstrap.servers' = '{args.bootstrap}',
            'properties.group.id' = '{args.group_id}',
            'scan.startup.mode' = '{args.startup}',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601',
            'json.ignore-parse-errors' = 'true'{bounded}
        )
    """)

    # --- Sink: in kết quả window ra log ---
    t_env.execute_sql("""
        CREATE TABLE window_stats (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            n_events BIGINT,
            n_unique_events BIGINT,
            n_duplicate BIGINT,
            events_per_sec DOUBLE,
            f_correct_rate DOUBLE,
            f_burst_flag BOOLEAN
        ) WITH ('connector' = 'print')
    """)

    # --- Windowing: TUMBLE trên event-time ---
    query = f"""
        INSERT INTO window_stats
        SELECT
            window_start,
            window_end,
            COUNT(*)                                   AS n_events,
            COUNT(DISTINCT event_id)                   AS n_unique_events,
            COUNT(*) - COUNT(DISTINCT event_id)        AS n_duplicate,
            COUNT(*) * 1.0 / {args.window_sec}         AS events_per_sec,
            ROUND(
                SUM(CASE WHEN event_type = 'question_answered' AND is_correct THEN 1 ELSE 0 END) * 1.0
                / NULLIF(SUM(CASE WHEN event_type = 'question_answered' THEN 1 ELSE 0 END), 0), 3
            )                                          AS f_correct_rate,
            COUNT(*) * 1.0 / {args.window_sec} > {args.burst_eps} AS f_burst_flag
        FROM TABLE(TUMBLE(TABLE events, DESCRIPTOR(event_timestamp), INTERVAL '{args.window_sec}' SECOND))
        GROUP BY window_start, window_end
    """
    if args.explain:
        print(t_env.explain_sql(query))
        return
    t_env.execute_sql(query)


if __name__ == "__main__":
    main()
