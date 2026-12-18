# Flink Streaming — xử lý lỗi streaming (Phase 7)

Xử lý luồng sự kiện học viên real-time: **Kafka → Flink → Bronze**.

```
stream_generator.py ──event JSON──► Kafka (toeic.events) ──► Flink ──► Bronze (MinIO)
   (Producer)         burst/late/dup         3 partition      windowing    stream_events/
```

- Generator: [`generator/stream_generator.py`](../generator/stream_generator.py)
- Flink windowing: [`processing/flink/flink_stream.py`](../processing/flink/flink_stream.py)
- Submit job (đọc config): [`processing/flink/run_flink_job.py`](../processing/flink/run_flink_job.py)
- Benchmark burst: [`processing/flink/burst_benchmark.py`](../processing/flink/burst_benchmark.py)
- Flink → Bronze: [`processing/flink/flink_to_bronze.py`](../processing/flink/flink_to_bronze.py)

---

## 1. Data Generator streaming

Mỗi event có **2 mốc thời gian**: `event_timestamp` (lúc sự kiện xảy ra) vs `created_ts` (lúc
bản ghi được tạo/gửi). Cố tình cài **3 lỗi streaming**:

| Lỗi | Cách cài | Tham số (`streaming:` trong config) |
|-----|----------|---------|
| **Burst** | mode `realtime`: 30s burst mỗi 120s (x10 tốc độ) — mô phỏng spike 19-22h; mode `backlog`: bắn dồn 1 triệu event không nghỉ | `normal_eps`, `burst_eps`, `burst_period_sec`, `burst_duration_sec`, `backlog_events` |
| **Late arrival / out-of-order** | ~12% event có `event_timestamp` sớm hơn `created_ts` 1-30 phút | `late_arrival_rate`, `late_delay_sec` |
| **Duplicate** | ~1.5% event gửi lại cùng `event_id` (chọn trong 300 event gần nhất) | `duplicate_rate`, `duplicate_lookback` |

### Generator configuration
Toàn bộ tham số streaming khai báo ở **một chỗ**: mục `streaming:` trong
[`generator/config.yaml`](../generator/config.yaml). Generator đọc trực tiếp; job Flink nhận qua
`run_flink_job.py` (image Flink không có PyYAML nên script ở host đọc config rồi truyền tham số).

| Tham số | Giá trị | Ai dùng | Ý nghĩa |
|---|---|---|---|
| `topic` | `toeic.events` | generator, Flink | topic Kafka (3 partition) |
| `bootstrap_servers` / `flink_bootstrap` | `localhost:9092` / `kafka:29092` | generator / Flink | địa chỉ Kafka từ host / trong mạng compose |
| `normal_eps` | 40 | generator, Flink | tốc độ bình thường (event/giây); cũng là gốc để tính ngưỡng burst |
| `burst_eps` | 400 | generator | tốc độ trong khung burst |
| `burst_period_sec` / `burst_duration_sec` | 120 / 30 | generator | mỗi 120 giây có 30 giây burst. Chu kỳ phải **dài hơn window** (xem mục 2b) |
| `backlog_events` | 1.000.000 | generator (mode backlog) | số event bắn dồn cho benchmark |
| `late_arrival_rate` / `late_delay_sec` | 0.12 / [60, 1800] | generator | tỷ lệ event tới muộn và độ trễ (giây) |
| `duplicate_rate` / `duplicate_lookback` | 0.015 / 300 | generator | tỷ lệ gửi lại và phạm vi chọn event để gửi lại |
| `window_sec` | 30 | Flink | độ dài TUMBLE window |
| `watermark_delay_sec` | 5 | Flink | watermark = `event_timestamp - 5s` |
| `burst_factor` | 3 | Flink | cờ burst khi `events_per_sec > 3 x normal_eps` (= 120) |
| `dedup_ttl_sec` | 3600 | Flink | thời gian Flink nhớ `event_id` đã thấy để bỏ bản trùng (state TTL) |

Chạy:
```bash
uv run python generator/stream_generator.py --events 5000                               # realtime
uv run python generator/stream_generator.py --duration-sec 390                          # realtime 6,5 phút
uv run python generator/stream_generator.py --mode backlog --topic toeic.events.burst   # spike
```

---

## 2. Flink processing — event-time + watermark + windowing + dedup

### Source: Kafka + event-time + watermark
Khai báo `event_timestamp` là **event-time attribute** và **watermark** trễ 5 giây (chịu được
out-of-order tới 5s; muộn hơn bị coi là late):

```sql
CREATE TABLE events (
    event_id STRING, event_type STRING,
    event_timestamp TIMESTAMP(3), created_ts TIMESTAMP(3),
    user_id INT, question_id INT, part INT, is_correct BOOLEAN,
    WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
) WITH ('connector'='kafka', 'topic'='toeic.events',
        'properties.bootstrap.servers'='kafka:29092', 'format'='json', ...)
```

### Dedup theo `event_id` (trước khi tính window)
Generator gửi lại ~1,5% event với **cùng `event_id`** (mô phỏng producer retry). Job giữ **bản đầu tiên**
của mỗi `event_id`, bỏ các bản sau:

```sql
CREATE TEMPORARY VIEW events_dedup AS
SELECT event_id, event_type, event_timestamp, created_ts, user_id, question_id, part, is_correct
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
    FROM events                          -- proc_time AS PROCTIME(): lúc Flink nhận event
)
WHERE rn = 1
```

- **Cách Flink chạy:** shuffle theo `hash(event_id)` → operator `Deduplicate(keep=[FirstRow], key=[event_id])`.
  Mỗi `event_id` đã thấy được lưu trong **keyed state**; bản trùng tới sau bị bỏ ngay, không phát gì ra.
- **Vì sao `ORDER BY proc_time` + `rn = 1`:** đây là mẫu "keep first row" chuẩn của Flink. Kết quả là luồng
  **append-only** (không có bản ghi sửa/xoá) và `event_timestamp` vẫn là event-time attribute → window
  TUMBLE phía sau chạy bình thường. Nếu giữ bản cuối (`DESC`) thì Flink phải phát lệnh sửa (retract), window TVF không nhận.
- **State TTL:** `table.exec.state.ttl = dedup_ttl_sec` (3600 s). Bản trùng chỉ tới sau vài giây, nên nhớ 1 giờ là
  dư; sau đó Flink xoá `event_id` cũ để state không phình mãi. Đổi lại: bản trùng tới muộn hơn 1 giờ sẽ lọt qua.
  State của window tự dọn khi window đóng, không bị TTL ảnh hưởng.
- Bật/tắt bằng `--dedup on|off` (mặc định `on`) để so sánh.

### Windowing (rubric: capture đoạn code window)
**TUMBLE 30s** trên event-time (đọc từ `events_dedup`), tính `f_correct_rate` (đại diện `f_correct_rate_60m`),
đếm event, cột kiểm chứng `n_duplicate` (`n_events` - `COUNT(DISTINCT event_id)`, sau dedup phải = 0) và cờ burst:

```sql
INSERT INTO window_stats
SELECT
    window_start, window_end,
    COUNT(*)                            AS n_events,
    COUNT(DISTINCT event_id)            AS n_unique_events,
    COUNT(*) - COUNT(DISTINCT event_id) AS n_duplicate,
    COUNT(*) * 1.0 / 30                 AS events_per_sec,
    ROUND(SUM(CASE WHEN event_type='question_answered' AND is_correct THEN 1 ELSE 0 END) * 1.0
          / NULLIF(SUM(CASE WHEN event_type='question_answered' THEN 1 ELSE 0 END), 0), 3) AS f_correct_rate,
    COUNT(*) * 1.0 / 30 > 120           AS f_burst_flag   -- 120 = burst_factor x normal_eps (config)
FROM TABLE(TUMBLE(TABLE events_dedup, DESCRIPTOR(event_timestamp), INTERVAL '30' SECOND))
GROUP BY window_start, window_end
```

### Xử lý 3 lỗi — bằng chứng

| Lỗi | Xử lý | Bằng chứng |
|-----|-------|-----------|
| **Late/out-of-order** | event-time + watermark (event muộn quá watermark bị loại; event lệch được xếp đúng window event-time) | Flink UI: **Low Watermark** advancing |
| **Duplicate** | dedup `ROW_NUMBER` keep-first theo `event_id` + state TTL, trước khi tính window | [mục 2c](#2c-test-dedup): `n_duplicate` 13.211 → **0** ở window burst; realtime: 0 ở mọi window |
| **Burst** | Kafka làm bộ đệm + backpressure; parallelism = số partition; local-global + split distinct aggregation. `f_burst_flag` chỉ để giám sát | [mục 2b](#2b-xử-lý-burst--baseline--optimized): cùng backlog 1 triệu event, 3,17s → 2,67s; dữ liệu shuffle 1.000.000 → ~19.000 record |

Kết quả window (print sink):
```
+I[03:01,    03:01:30,  515,  507,  8,  0.411, false]
+I[03:01:30, 03:02,    3028, 2986, 42,  0.532, true ]
+I[03:05:30, 03:06,    4712, 4638, 74,  0.508, true ]
```

![Flink UI job](images/phase7/flink-ui-job.png)
*Flink UI: job Source(P2) → Window → Sink, RUNNING, Low Watermark (event-time), backpressure 0%.*

![Flink window output](images/phase7/flink-window-output.png)
*Kết quả window: n_events / n_unique / n_duplicate / f_correct_rate / f_burst_flag.*

---

## 2b. Xử lý burst — baseline → optimized

### Burst gây ra vấn đề gì
Khi lượng event tăng vọt (19-22h, sát ngày thi), job streaming gặp:
1. **Lag tăng**: Flink đọc không kịp, event dồn lại trong Kafka, kết quả window ra trễ.
2. **Nút cổ chai ở bước aggregation**: query chỉ `GROUP BY window_start, window_end` nên **mọi event
   của 1 window phải về cùng 1 subtask**. Thêm `COUNT(DISTINCT event_id)` thì subtask đó phải giữ
   **mọi** `event_id` trong state. Burst càng lớn, subtask này càng quá tải → backpressure ngược lên Source.

`f_burst_flag` chỉ **phát hiện** burst (giám sát / làm feature giờ cao điểm cho ML), không phải cách xử lý.

### Cách xử lý
| Cơ chế | Cấu hình | Tác dụng |
|---|---|---|
| Kafka làm bộ đệm bền + backpressure | (có sẵn) | Burst dồn ở Kafka, Flink kéo theo sức của mình, **không mất dữ liệu**; lag tăng rồi giảm về 0 |
| Parallelism = số partition | `parallelism.default = 3`, `taskmanager.numberOfTaskSlots: 3` | Baseline chạy p=2 với 3 partition → 1 subtask gánh 2 partition. Optimized: mỗi subtask đúng 1 partition |
| Local-global aggregation | `table.optimizer.agg-phase-strategy = TWO_PHASE` | Mỗi subtask **gộp cục bộ** trước khi gửi qua mạng → subtask cuối chỉ nhận kết quả từng phần |
| Split distinct | `table.optimizer.distinct-agg.split.enabled = true` (64 bucket) | Chia `COUNT(DISTINCT event_id)` theo `hash(event_id) % 64` để **3 subtask cùng đếm**, rồi cộng lại |
| Source idle-timeout | `table.exec.source.idle-timeout = 10 s` | Sau burst, partition nào rảnh không làm kẹt watermark → window vẫn đóng đúng hạn |

Code: hàm `configure()` trong [`flink_stream.py`](../processing/flink/flink_stream.py), chọn bằng `--mode baseline|optimized`.

### Execution plan (`run_flink_job.py --mode <mode> --explain`)
Baseline — toàn bộ event đổ về **1** subtask (`distribution=[single]`) rồi mới đếm distinct:
```
WindowAggregate(... COUNT(*), COUNT(DISTINCT event_id) ...)
+- Exchange(distribution=[single])
   +- Calc(...)
      +- TableSourceScan(events, watermark=[event_timestamp - 5s])
```
Optimized — chia theo bucket rồi gộp 2 tầng:
```
GlobalWindowAggregate(...)                                 ← 1 subtask, chỉ nhận kết quả từng phần
+- Exchange(distribution=[single])
   +- LocalWindowAggregate(...)
      +- GlobalWindowAggregate(groupBy=[$f5], COUNT(DISTINCT event_id) ...)   ← 3 subtask song song
         +- Exchange(distribution=[hash[$f5]])
            +- LocalWindowAggregate(groupBy=[$f5], ...)    ← gộp cục bộ ngay sau Source
               +- Calc(..., MOD(HASH_CODE(event_id), 64) AS $f5)
                  +- TableSourceScan(events, ..., idletimeout=[10000])
```

### Thí nghiệm: "backlog spike"
[`burst_benchmark.py`](../processing/flink/burst_benchmark.py) tạo burst lớn nhất có thể và **lặp lại được**:
1. Bắn dồn **1.000.000 event** vào topic riêng `toeic.events.burst` (3 partition) trong ~11 giây
   (~90 nghìn event/giây, gấp ~225 lần tốc độ burst realtime).
2. Submit job ở chế độ `--bounded`: đọc từ offset đầu tới offset cuối rồi dừng. Job phải "nuốt" cả
   backlog một lúc — đúng tình huống sau một đợt burst dồn vào Kafka.
3. Job FINISHED → lấy `duration` do Flink ghi (ms) và số record từng vertex. Mỗi mode chạy **3 lần**, lấy median.
4. Trong lúc chạy, poll REST mỗi 0,5 giây để ghi `pendingRecords` (lag Kafka).

```bash
uv run python processing/flink/burst_benchmark.py            # kết quả: docs/benchmarks/flink_burst.json
```

### Kết quả (1 TaskManager, 16 core, cùng 1 backlog)
| | Baseline | Optimized |
|---|---|---|
| Thời gian xử lý (3 lần) | 3,17 / 3,07 / 4,16 s | 2,90 / 2,67 / 2,55 s |
| **Median** | **3,17 s** | **2,67 s** (−16%) |
| Throughput median | 315.060 rec/s | 374.813 rec/s (+19%) |
| Record gửi qua mạng tới bước aggregation | **1.000.000** (84,9 MB), tất cả về 1 subtask | **17.351–19.482** (54,8 MB), chia cho 3 subtask |
| Record tới subtask cuối cùng | 1.000.000 | **180** |
| Lag Kafka ở giây ~2,6 sau khi submit | 172.918–483.561 event chưa đọc | 0–122.018 event chưa đọc |

**Kết quả không đổi:** cả 6 lần chạy cho cùng 1 dòng cho window burst →
tối ưu không làm sai hay mất dữ liệu:
```
+I[2026-12-16T04:09, 2026-12-16T04:09:30, 880368, 867157, 13211, 29345.6, 0.5, true]
```

![Flink burst baseline](images/phase7/flink-burst-baseline.png)
*Baseline: Source (p=2) → GLOBAL → WindowAggregate (p=1). Subtask aggregation nhận đủ 1.000.000 record / 84,9 MB.*

![Flink burst optimized](images/phase7/flink-burst-optimized.png)
*Optimized: Source + LocalWindowAggregate (p=3) → HASH → GlobalWindowAggregate theo bucket (p=3) → GLOBAL → subtask cuối (p=1).
Chỉ 17.351 record qua mạng, subtask cuối nhận 180 record.*

### Test realtime: cờ burst trên luồng liên tục
Job optimized chạy **liên tục** trên topic thật `toeic.events` (`--startup latest-offset` để bỏ qua dữ
liệu cũ), trong lúc generator bắn realtime 390 giây:

```bash
uv run python processing/flink/run_flink_job.py --mode optimized --startup latest-offset
uv run python generator/stream_generator.py --duration-sec 390
```

**Vì sao đổi chu kỳ burst:** bản đầu dùng 5s burst mỗi 20s, ngắn hơn window 30s. Khi đó mỗi window luôn
chứa 1–2 đoạn burst, tốc độ dao động ~100–160 event/giây quanh ngưỡng 120, nên cờ bật/tắt theo độ lệch
giữa window và chu kỳ chứ không theo burst thật. Đổi thành **30s burst mỗi 120s**: generator và TUMBLE
window cùng căn theo epoch, nên mỗi khung burst rơi trọn vào 1 window, 3 window sau hoàn toàn bình thường.

Kết quả (generator: 50.323 event trong 390s; window cuối 04:32:00 chưa đóng vì không còn event đẩy watermark):
```
window_start  window_end  n_events n_unique n_dup events_per_sec f_correct_rate f_burst_flag
04:25:30      04:26:00        708      695    13      23.6         0.446        false   ← generator bắt đầu 04:25:40
04:26:00      04:26:30     10.177   10.029   148     339.2         0.510        true    ← burst
04:26:30      04:27:00      1.054    1.041    13      35.1         0.466        false
04:27:00      04:27:30      1.071    1.055    16      35.7         0.422        false
04:27:30      04:28:00      1.052    1.043     9      35.1         0.500        false
04:28:00      04:28:30     10.182   10.022   160     339.4         0.524        true    ← burst
04:28:30      04:29:00      1.076    1.061    15      35.9         0.508        false
04:29:00      04:29:30      1.067    1.053    14      35.6         0.473        false
04:29:30      04:30:00      1.080    1.063    17      36.0         0.430        false
04:30:00      04:30:30     10.231   10.074   157     341.0         0.501        true    ← burst
04:30:30      04:31:00      1.058    1.045    13      35.3         0.407        false
04:31:00      04:31:30      1.060    1.047    13      35.3         0.621        false
04:31:30      04:32:00      1.076    1.066    10      35.9         0.591        false
```
- Cờ bật **đúng 3 window burst** (~340 event/giây, gấp ~10 lần), mọi window khác ~35 event/giây → `false`.
- Số event khớp lý thuyết: burst 30s × 400 eps × 88% đúng giờ ≈ 10.560; bình thường 30s × 40 × 88% ≈ 1.056
  (12% event late bị watermark loại).
- Job chạy 7 phút, **0 exception**, không restart.

### Giới hạn của thí nghiệm
- Chạy trên **1 máy** (1 TaskManager): mọi subtask dùng chung CPU, và phần lớn thời gian là parse JSON
  ở Source, nên tốc độ chỉ tăng ~16%. Lợi ích chính là **bỏ nút cổ chai 1 subtask** (record tới đó
  giảm từ 1 triệu xuống 180); khi chạy nhiều TaskManager hoặc burst lớn hơn, khoảng cách sẽ rõ hơn.
- `duration` gồm cả thời gian khởi động job (~1 giây) cho cả 2 mode.
- Backlog giới hạn ở 1 triệu event do ổ đĩa máy dev gần đầy; metric busy/backpressure cập nhật 1s/lần
  nên quá thô cho job ~3 giây, không dùng làm bằng chứng.

---

## 2c. Test dedup

### Test 1 — cùng backlog, tắt vs bật dedup
Job optimized, chế độ bounded, trên topic `toeic.events.burst` (1.000.000 event, có ~1,5% gửi lại):
```bash
uv run python processing/flink/run_flink_job.py --topic toeic.events.burst --bounded --dedup off --group-id t-off
uv run python processing/flink/run_flink_job.py --topic toeic.events.burst --bounded --dedup on  --group-id t-on
```

| Window burst 04:09:00–04:09:30 | n_events | n_unique_events | n_duplicate | f_correct_rate |
|---|---|---|---|---|
| `--dedup off` | 880.368 | 867.157 | **13.211** | 0,500 |
| `--dedup on` | 867.157 | 867.157 | **0** | 0,499 |

- Bật dedup: `n_events` bằng **đúng** số `event_id` khác nhau khi tắt dedup (867.157) → bỏ đủ 13.211 bản
  trùng, không bỏ nhầm event nào. Lặp lại 3 lần với `off`, window burst cho cùng 1 kết quả.
- `n_duplicate = 0` ở **cả 60 window**, và ở mọi window `n_events(on) ≤ n_unique(off)`.
- Thời gian xử lý tăng 2,6 s → 3,4 s: dedup thêm 1 lần shuffle toàn bộ event theo `hash(event_id)`
  (chia cho 3 subtask nên không tạo lại nút cổ chai 1 subtask như baseline).

**Lưu ý về 59 window "late":** các window trước 04:09 chỉ gồm event tới muộn 1–30 phút. Khi replay
backlog, Flink đọc 1 triệu event trong ~3 giây còn watermark chỉ cập nhật 200 ms/lần, nên số event muộn
lọt qua trước khi watermark tăng **thay đổi giữa các lần chạy** (cùng `--dedup off`: 10.156 / 7.249 /
10.037 event). Vì vậy không so được từng window late giữa 2 chế độ; chỉ kiểm được `n_duplicate = 0`
và `n_events(on) ≤ n_unique(off)`.

### Test 2 — realtime trên `toeic.events`
Job optimized (dedup on) chạy liên tục, generator bắn 270 giây (31.597 event, ~1,5% gửi lại):
```
window_start  window_end  n_events n_unique n_dup events_per_sec f_correct_rate f_burst_flag
04:41:00      04:41:30      1.059    1.059     0      35.3        0.458         false
04:41:30      04:42:00      1.053    1.053     0      35.1        0.556         false
04:42:00      04:42:30     10.042   10.042     0     334.7        0.499         true
04:42:30      04:43:00      1.048    1.048     0      34.9        0.443         false
04:43:00      04:43:30      1.060    1.060     0      35.3        0.496         false
04:43:30      04:44:00      1.039    1.039     0      34.6        0.507         false
04:44:00      04:44:30     10.039   10.039     0     334.6        0.525         true
04:44:30      04:45:00      1.069    1.069     0      35.6        0.443         false
```
- `n_duplicate = 0` ở mọi window. So với test realtime không dedup ở mục 2b (window burst 10.177–10.231
  event, trong đó 148–160 bản trùng), window burst giờ còn ~10.040 event, khớp số event không trùng.
- Cờ burst vẫn đúng 2 window burst. Job chạy 284 giây, 0 exception.
- (Window đầu tiên có thêm 1 event muộn 26 phút lọt qua vì lúc đó watermark chưa tăng; bỏ qua.)

---

## 3. Ghi stream RAW vào Bronze (MinIO)

Job [`flink_to_bronze.py`](../processing/flink/flink_to_bronze.py) đọc Kafka → ghi **RAW**
(append-only, giữ nguyên lỗi kể cả duplicate) ra `s3a://bronze/stream_events/` (JSON, partition
theo ngày `dt`). File được finalize qua **checkpoint** (30s).

> **Kiến trúc:** Bronze = raw nên KHÔNG dedup khi ghi (giống offline: Bronze giữ dup, Silver mới
> dedup). Dedup theo `event_id` nằm ở job windowing `flink_stream.py` (mục 2 và 2c).

![Bronze stream events](images/phase7/bronze-stream-events.png)
*MinIO: bronze/stream_events/dt=2026-07-22/ — file part-* raw event, partition theo ngày.*

---

## 4. Hạ tầng

| Service | Vai trò | Port |
|---------|---------|------|
| Kafka (KRaft) | message broker topic `toeic.events` | 9092 |
| Flink jobmanager | điều phối + Flink UI | 8082 |
| Flink taskmanager | thực thi (3 slots = 3 partition) | — |

Submit job windowing (tham số lấy từ config): `uv run python processing/flink/run_flink_job.py --mode optimized`

Submit job ghi Bronze: `docker compose exec flink-jobmanager flink run -d -py /opt/flink/jobs/flink_to_bronze.py`

Jobmanager đặt `metrics.fetcher.update-interval: 1000` để Flink UI/REST cập nhật metric mỗi giây (mặc định 10s).
