# Lineage tự sinh từ Spark (OpenLineage → DataHub)

Novel idea 2. Mục governance ([governance.md](governance.md)) nối pipeline với bảng bằng cách **khai
báo tay** trong [`pipelines.yml`](../governance/datahub/pipelines.yml): task nào đọc/ghi bảng nào.
Cách này có một điểm yếu: code Spark đổi bảng đọc/ghi mà quên sửa `pipelines.yml` thì lineage trên
DataHub sai mà không ai biết.

Ý tưởng: để **chính Spark báo lineage lúc chạy**. Mỗi job Spark do Airflow gọi được gắn một listener
theo chuẩn mở [OpenLineage](https://openlineage.io). Listener đọc execution plan của Spark, biết job
thật sự đọc bảng nào, ghi bảng nào, cột nào sinh ra từ cột nào, rồi gửi thẳng lên DataHub.

## 1. Cách hoạt động

```mermaid
flowchart LR
    A["Airflow task<br/>BashOperator"] -- "docker exec spark-submit<br/>+ listener conf" --> S["Spark job<br/>(driver)"]
    S -- "đọc / ghi" --> D[("MinIO Delta<br/>Postgres JDBC")]
    S -. "SparkListener event<br/>→ OpenLineage" .-> L["DatahubSparkListener"]
    L -- "REST: lineage bảng + cột<br/>+ lịch sử chạy" --> DH["DataHub GMS"]
    Y["pipelines.yml<br/>(task Python + link task ↔ job)"] -- emit_pipelines.py --> DH
```

| Thành phần | Ở đâu | Làm gì |
|---|---|---|
| Listener | `--packages io.acryl:acryl-spark-lineage_2.12:0.2.18` trong [`common.py`](../pipelines/airflow/dags/common.py) | listener của DataHub, xây trên thư viện OpenLineage cho Spark |
| Bật listener | `spark.extraListeners=datahub.spark.DatahubSparkListener` | Spark gọi listener ở mỗi bước đọc/ghi |
| Nơi gửi | `spark.datahub.rest.server={{ var.value.datahub_gms }}` | `http://host.docker.internal:8085` (Airflow Variable có sẵn từ phần governance) |
| Tên job | `spark.datahub.flow_name={{ dag.dag_id }}.{{ task.task_id }}` | mỗi task Spark thành 1 job riêng trên DataHub, vd `dp2_silver_gold.ingest.gold_fact` |
| Tên dataset | `metadata.include_scheme=false`, `remove_partition_pattern='/[a-z_]+=[^/]*'` | `s3a://silver/stg_users` → `silver/stg_users`, bỏ thư mục partition `signup_date=...`: trùng đúng URN đang có |
| Schema | `metadata.dataset.materialize=true`, `include_schema_metadata=true` | gửi kèm schema bảng đọc/ghi, để UI vẽ được lineage **mức cột** cho cả bảng trên MinIO |

Mọi job Spark do Airflow gọi đều đi qua `spark_submit()`, nên chỉ cần sửa **một chỗ**, không đụng
code job.

**Vì sao bản 0.2.18.** Container Spark dùng **Java 11**. Các bản listener mới (1.5.x) build cho Java 21
(bytecode major 65) nên không nạp được; 0.2.18 build cho Java 8 (major 52), chạy được trên Java 11.

**Tên bảng Postgres phải có schema.** Listener đặt tên dataset theo `dbtable` của JDBC: ghi
`dim_user` thì ra `toeic.dim_user`, lệch URN `toeic.public.dim_user` mà recipe Postgres và data
contract đang dùng (DataHub sẽ có 2 bảng trùng). `gold_dim.py` / `gold_fact.py` thêm hàm `qualified()`
để luôn ghi `public.dim_user`; `feature_offline.py` mặc định `--target public.feat_user_90d`.

## 2. Hai nguồn lineage

| Loại task | Lineage lấy từ | Task |
|---|---|---|
| Spark ghi bảng | **listener, tự sinh mỗi lần chạy** | `ingest_bronze`, `ingest.silver_transform`, `ingest.gold_dim`, `ingest.gold_fact`, `feature_offline` |
| Python (không qua Spark) | khai báo tay trong `pipelines.yml` | `validate_gold`, `validate_features`, `publish_features` |
| Spark chỉ đọc | khai báo tay (xem giới hạn) | `validate_bronze` |

Trong `pipelines.yml`, task Spark ghi bảng **không còn `inputs`/`outputs`**, chỉ có `engine: spark`.
[`emit_pipelines.py`](../governance/datahub/emit_pipelines.py) dùng cờ này để **nối task Airflow với
job Spark** của nó: task Airflow có property `spark_job` = URN job Spark và nhận job đó làm upstream.
Trên DataHub đi được từ pipeline Airflow → task → job Spark → bảng.

## 3. Thí nghiệm

### 3a. Bỏ khai báo tay, lineage vẫn đủ
Xoá IO của 5 task Spark khỏi `pipelines.yml`, chạy lại `emit_pipelines.py` (lúc này DataHub không còn
lineage nào cho các task đó), rồi chạy 3 DAG bằng `airflow dags test <dag> <now> --use-executor`.
Hỏi DataHub (GraphQL `searchAcrossLineage`, độ sâu 1) lineage của từng job Spark:

| Job Spark (tự sinh) | Đọc | Ghi | Cạnh mức cột |
|---|---|---|---:|
| `dp1_ingest_bronze.ingest_bronze` | `landing/*` (7) | `bronze/raw_*` (7) | 47 |
| `dp2_silver_gold.ingest.silver_transform` | `bronze/raw_*` (7) | `silver/stg_*` (7) | 47 |
| `dp2_silver_gold.ingest.gold_dim` | `stg_users`, `stg_questions`, `stg_mock_tests`, `stg_attempt_answers` | `dim_user`, `dim_question`, `dim_test`, `dim_date` | 26 |
| `dp2_silver_gold.ingest.gold_fact` | `stg_attempt_answers`, `stg_test_attempts`, `dim_user`, `dim_question`, `dim_test` | `fact_question_attempt`, `fact_mock_test_result`, `obt_student_learning_performance` | 24 |
| `dp3_feature_offline.feature_offline` | `stg_attempt_answers`, `stg_test_attempts`, `stg_users` | `staging.feat_user_90d` | 8 |

Khớp với bảng khai báo tay trước đây (mục 3 của [governance.md](governance.md)), kể cả chi tiết dễ quên
như `gold_fact` đọc lại `dim_*` từ Postgres. Mỗi job còn có tab **Runs** (lịch sử từng lần chạy,
SUCCESS/FAIL), thứ mà khai báo tay không có.

![Lineage ingest_bronze](images/phase10/dp1-lineage.png)
*Job `dp1_ingest_bronze.ingest_bronze`: `landing/*` → job → `bronze/raw_*`, không có dòng khai báo tay nào.*

![Lineage gold_fact](images/openlineage/gold_fact_lineage.png)
*`fact_question_attempt` do job Spark `gold_fact` ghi; job đọc `dim_*` (Postgres) và `stg_*` (MinIO).*

### 3b. Đổi code, lineage tự cập nhật
Sửa [`feature_offline.py`](../processing/spark/feature_offline.py): chỉ tính feature cho user có trong
master data, bằng `left_semi` join với `silver/stg_users`. Đây là **bảng đọc mới**, không khai báo ở
đâu cả. Chạy lại DP3, không sửa `pipelines.yml`:

| | Trước | Sau |
|---|---|---|
| Input của job `feature_offline` | `stg_attempt_answers`, `stg_test_attempts` | + **`stg_users`** |
| `stg_users` được dùng bởi | `gold_dim` | `gold_dim`, **`feature_offline`** |
| Kết quả DP3 | 34.132 dòng, 7/7 PASS | 34.132 dòng, 7/7 PASS (mọi user đều có trong `stg_users`) |

![Trước](images/openlineage/feature_offline_before.png)
*Trước: job `feature_offline` đọc 2 bảng.*

![Sau](images/openlineage/feature_offline_after.png)
*Sau khi thêm join: `silver/stg_users` tự xuất hiện làm input.*

Listener gửi lại lineage mỗi lần chạy theo kiểu **thay thế** (mặc định `spark.datahub.patch.enabled=false`),
nên lineage trên DataHub luôn là của lần chạy gần nhất.

### 3c. Lineage mức cột
Listener gửi `fineGrainedLineages`: cột đích sinh ra từ những cột nguồn nào. Ví dụ chọn
`f_listening_acc_90d` của `staging.feat_user_90d`:

![Column lineage](images/openlineage/column_lineage.png)
*`f_listening_acc_90d` ← `part`, `is_correct`, `attempt_date`, `attempt_id` (stg_attempt_answers) +
`attempt_id`, `user_id`, `start_ts` (stg_test_attempts) + `user_id` (stg_users).*

Lưu ý: OpenLineage tính cả **cột dùng để join/lọc** là nguồn của mọi cột đích (nên `user_id` của
`stg_users` nối tới mọi feature). Lineage mức cột vì vậy "rộng" hơn công thức thật, nhưng đủ để trả lời
"đổi/xoá cột này thì feature nào bị ảnh hưởng".

## 4. Sự cố phát hiện khi chạy lại DP2

Lần chạy DP2 đầu tiên với listener **fail ở `gold_dim`**:
`cannot drop table dim_user because other objects depend on it`. Không do listener: Gold có khoá
ngoại fact → dim (thêm bởi [`add_gold_constraints.py`](../processing/add_gold_constraints.py) để vẽ ERD),
mà Spark JDBC ghi đè (`mode("overwrite")`) = `DROP TABLE` rồi tạo lại, PostgreSQL chặn DROP bảng đang
bị FK tham chiếu. Lỗi có sẵn từ khi thêm FK, chỉ lộ ra khi chạy lại DP2.

Sửa: DAG DP2 thêm 2 task quanh bước ghi Gold:

```
silver_transform → drop_gold_fk → gold_dim → gold_fact → add_gold_constraints → validate_gold
```

`drop_gold_fk` chạy `add_gold_constraints.py --drop-fk` (gỡ 6 FK), `add_gold_constraints` chạy lại
script để gắn PK + FK trên dữ liệu mới (FK chỉ gắn khi 0 orphan). Kết quả: DP2 success, 6 FK + 4 PK
có lại, `validate_gold` 16/16 PASS.

## 5. Giới hạn

- **Job chỉ đọc không có lineage.** Listener 0.2.18 không gửi lineage cho job không ghi gì
  (`validate_bronze` hiện "IN: []"), nên task này vẫn khai báo tay.
- **Task Python** (`validate_*`, `publish_features`) không qua Spark, listener không thấy, vẫn khai báo
  tay. Muốn tự động phải gắn OpenLineage cho Airflow (provider `apache-airflow-providers-openlineage`),
  chưa làm.
- **Schema bảng Postgres bị ghi đè tạm.** Với bảng Spark ghi, listener gửi schema theo kiểu Spark
  (`long`, `double`, `timestamp_ntz`) thay cho kiểu mà recipe Postgres lấy (`BIGINT`, …), cho tới lần chạy
  `publish_governance.sh` tiếp theo. Tên cột giống nhau nên data contract không ảnh hưởng. (Đã thấy trên
  `staging.feat_user_90d`; các lần chạy DP1/DP2 ở mục 3a diễn ra trước khi bật tuỳ chọn schema.)
- **Bản listener cũ.** Bị kẹt ở 0.2.18 vì Java 11; nâng Spark image lên Java 17/21 thì dùng được bản mới.
- **Chưa thử listener khi DataHub tắt.** Không kiểm job Spark có bị chậm/lỗi khi GMS không phản hồi.

## 6. Chạy lại

```bash
bash governance/datahub/publish_governance.sh        # schema + pipeline (+ link task ↔ job Spark) + contract
docker exec toeic-airflow airflow dags test dp2_silver_gold "$(date -u +%Y-%m-%dT%H:%M:%S)" --use-executor
# DataHub UI: Task "dp2_silver_gold.ingest.gold_fact" -> tab Lineage / Runs
```
