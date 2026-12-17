# Orchestration — Airflow (Phase 9 / DP1-DP2-DP3)

Gói 3 pipeline (DP1/DP2/DP3) thành DAG Airflow, mỗi DAG có **2 stage: ingest → validate**, chạy
theo lịch `@daily`, có retry + backoff.

- DAGs: [`pipelines/airflow/dags/`](../pipelines/airflow/dags/) (`dp1_ingest_bronze.py`,
  `dp2_silver_gold.py`, `dp3_feature_offline.py`, `common.py`)
- Airflow chạy **standalone** (1 container: webserver + scheduler + SQLite), UI cổng 8083.

---

## 1. Ba DAG (mỗi DAG = 1 pipeline, 2 stage)

| DAG | Stage ingest | Stage validate |
|-----|--------------|----------------|
| **dp1_ingest_bronze** | `ingest_bronze` (landing → Bronze Delta) | `validate_bronze` (data contract DP1, 12 check) |
| **dp2_silver_gold** | TaskGroup `ingest`: `silver_transform → drop_gold_fk → gold_dim → gold_fact → add_gold_constraints` | `validate_gold` (data contract DP2, 16 check) |
| **dp3_feature_offline** | `feature_offline` (ghi `staging.feat_user_90d`) | `validate_features` (data contract DP3 trên staging, 7 check) → `publish_features` (staging → public). Write-Audit-Publish, xem [write_audit_publish.md](write_audit_publish.md) |

`default_args`: `retries=1`, `retry_delay=1 phút`, `retry_exponential_backoff=True` (backoff khi lỗi).

## 2. Spark được tích hợp vào Airflow thế nào

### Ý tưởng
Airflow **không chạy Spark trong container của mình**. Mỗi task Spark là một `BashOperator` chạy
đúng 1 lệnh:

```bash
docker exec toeic-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --packages ... --conf ... /opt/spark-apps/feature_offline.py
```

Tức là Airflow nhờ Docker chạy `spark-submit` **bên trong container spark-master** (nơi đã có sẵn
Spark, Java và code job), rồi chờ lệnh đó kết thúc.

```mermaid
sequenceDiagram
    autonumber
    participant SCH as Airflow scheduler
    participant TASK as Task feature_offline (BashOperator)
    participant DOCK as Docker daemon (host)
    participant DRV as spark-master: spark-submit (driver)
    participant MST as Spark master :7077
    participant EXE as spark-worker: executor
    participant DATA as MinIO (s3a) / Postgres (JDBC)
    SCH->>TASK: tới lịch / trigger -> chạy task
    TASK->>TASK: render lệnh: {{ var.value.* }}, {{ conn.postgres_gold.* }}
    TASK->>DOCK: docker exec toeic-spark-master spark-submit ... (qua /var/run/docker.sock)
    DOCK->>DRV: chạy spark-submit trong container spark-master (client mode)
    DRV->>MST: đăng ký application, xin executor
    MST->>EXE: cấp executor (2 core, 1 GiB)
    EXE->>DATA: đọc silver/stg_* (Delta), ghi feat_user_90d (JDBC)
    DRV-->>TASK: job xong -> spark-submit thoát với exit code
    TASK-->>SCH: exit 0 = success / khác 0 = failed -> retry
```

### 4 mảnh ghép làm việc này chạy được
| Mảnh | Ở đâu | Vì sao cần |
|---|---|---|
| docker CLI trong image Airflow | [`docker/Dockerfile.airflow`](../docker/Dockerfile.airflow) (`apt-get install docker.io`) | để BashOperator có lệnh `docker` |
| Mount docker socket | `docker-compose.yml`: `/var/run/docker.sock:/var/run/docker.sock` | lệnh `docker` trong Airflow nói chuyện với Docker daemon của máy host |
| Quyền dùng socket | `docker-compose.yml`: `group_add: ["973"]` (GID group docker của host) | user `airflow` không phải root vẫn được dùng socket |
| Code job trong spark-master | mount `./processing/spark:/opt/spark-apps` | `spark-submit /opt/spark-apps/<job>.py` thấy được file job |

### Lệnh spark-submit được dựng thế nào
Hàm `spark_submit(job)` trong [`common.py`](../pipelines/airflow/dags/common.py) ghép lệnh từ
hằng số `PACKAGES` và từ điển `SPARK_CONF`, chia theo nhóm:

| Nhóm | Tham số | Ý nghĩa |
|---|---|---|
| Cluster | `--master {{ var.value.spark_master }}` | gửi job tới Spark master `spark://spark-master:7077` |
| Thư viện | `--packages` delta-spark, hadoop-aws, postgresql, acryl-spark-lineage | Spark tự tải jar: đọc/ghi Delta, filesystem `s3a://`, JDBC Postgres, listener lineage |
| | `spark.jars.ivy=/tmp/.ivy2` | thư mục cache jar ghi được trong container |
| MinIO | `fs.s3a.endpoint`, `access.key`, `secret.key` | MinIO giả lập S3; key lấy từ env `"$MINIO_ROOT_USER"` |
| | `path.style.access=true`, `ssl.enabled=false` | MinIO dùng URL dạng `http://minio:9000/bucket/...`, không HTTPS |
| Delta | `spark.sql.extensions`, `spark.sql.catalog.spark_catalog` | bật Delta Lake cho Spark SQL |
| Postgres | `spark.pg.url/user/password` (conf tự đặt) | job đọc lại bằng `spark.conf.get("spark.pg.url")` để mở JDBC |
| Lineage | `spark.extraListeners=datahub.spark.DatahubSparkListener`, `spark.datahub.*` | listener OpenLineage gửi lineage bảng/cột + lịch sử chạy lên DataHub ([openlineage.md](openlineage.md)) |

**Config đọc lúc task chạy, không phải lúc parse DAG.** Giá trị viết bằng Jinja
(`{{ var.value.minio_endpoint }}`, `{{ conn.postgres_gold.host }}`) nên Airflow chỉ thay khi task
chạy. Bản trước gọi `Variable.get()` ở top-level của DAG, khiến scheduler truy vấn DB mỗi lần parse
file DAG (khoảng 30 giây một lần), là anti-pattern của Airflow.

**Không lộ mật khẩu.** Mật khẩu Postgres lấy từ Connection nên Airflow tự che thành `***` trong log
task (đã kiểm: log không chứa mật khẩu thật). Key MinIO để bash tự thay (`"$MINIO_ROOT_USER"`), nên lệnh hiển thị
chỉ có tên biến.

### Thành công / thất bại
`docker exec` trả về đúng exit code của `spark-submit`, còn `spark-submit` (client mode) chỉ thoát khi
job Spark kết thúc. Nhờ vậy:
- job chạy xong → exit 0 → task **success** → task sau (`validate_*`) mới chạy;
- job lỗi (exception, mất kết nối MinIO, …) → exit ≠ 0 → task **failed** → retry 1 lần sau 1 phút
  (`default_args`), hết retry thì DAG run failed và task validate không chạy.

### Task validate
| Loại task | Chạy ở đâu |
|---|---|
| `validate_bronze` | Spark (cùng cơ chế `docker exec ... spark-submit`), vì đọc bảng Delta trên MinIO |
| `validate_gold`, `validate_features` | ngay trong container Airflow (`python processing/validate_*.py`), nối `postgres:5432` |

Cả 3 chạy data contract trong `governance/contracts/` và gửi kết quả lên DataHub, xem [governance.md](governance.md).

### Vì sao chọn cách này
| Cách | Ưu | Nhược |
|---|---|---|
| **`docker exec` vào spark-master (đang dùng)** | image Airflow nhẹ (không cần Java/Spark); job chạy đúng môi trường Spark đã dựng; dễ debug (chạy tay đúng lệnh đó) | Airflow phải có quyền docker socket (gần như quyền root trên host); phụ thuộc tên container; chỉ hợp khi Airflow và Spark cùng 1 máy Docker |
| `SparkSubmitOperator` | chuẩn của Airflow, có connection `spark_default` | image Airflow phải cài Java + Spark cùng phiên bản với cluster (thêm khoảng 500 MB) |
| `DockerOperator` / `KubernetesPodOperator` | mỗi job 1 container riêng, cô lập | phải build image job riêng; hợp khi lên Kubernetes |

Môi trường production nên dùng `SparkSubmitOperator` hoặc chạy Spark trên Kubernetes, và không mount
docker socket vào Airflow.

### Bằng chứng: chạy thật DAG DP3 qua scheduler
Trigger `dp3_feature_offline` (run `manual_spark_demo_…`), log task `feature_offline` (rút gọn):
```
Running command: ['/usr/bin/bash', '-c', 'docker exec toeic-spark-master /opt/spark/bin/spark-submit
    --master spark://spark-master:7077 ... --conf spark.hadoop.fs.s3a.access.key="$MINIO_ROOT_USER"
    ... --conf spark.pg.password=*** /opt/spark-apps/feature_offline.py']
StandaloneSchedulerBackend: Connected to Spark cluster with app ID app-20261216083713-0003
Granted executor ID app-20261216083713-0003/0 on hostPort 172.18.0.9:43237 with 2 core(s), 1024.0 MiB RAM
>>> FEATURE OFFLINE OK: feat_user_90d -> PostgreSQL (34,132 dòng, rolling 90d point-in-time).
Command exited with return code 0
Marking task as SUCCESS. dag_id=dp3_feature_offline, task_id=feature_offline
```
Sau đó `validate_features` chạy và PASS 7/7. Cả DAG run **success**.

![Spark master apps](images/phase9/spark-master-apps.png)
*Spark Master UI: application `feature_offline` `app-20261216083713-0003` đúng ID trong log Airflow,
FINISHED sau 36 giây. (`validate_bronze` là 2 lần chạy task validate DP1; 2 dòng `feature_offline`
là run trigger tay và run theo lịch chạy cùng lúc khi bật DAG.)*

## 3. Connections & Variables (config tập trung, không hardcode)

Khai báo bằng biến môi trường `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*` trong service `airflow` của
`docker-compose.yml` (hiện trong Airflow UI), DAG đọc qua Jinja lúc chạy:

| Loại | Tên | Giá trị |
|------|-----|---------|
| Connection | `postgres_gold` | postgres:5432 / toeic |
| Variable | `spark_master` | spark://spark-master:7077 |
| Variable | `minio_endpoint` | http://minio:9000 |
| Variable | `datahub_gms` | http://host.docker.internal:8085 |

## 4. Bằng chứng

![Airflow DAGs list](images/phase9/airflow-dags-list.png)
*3 DAG (dp1/dp2/dp3), Failed 0, các run thành công (xanh), schedule @daily.*

![DP1 graph](images/phase9/dp1-graph.png)
*DP1: ingest_bronze → validate_bronze.*

![DP2 graph](images/phase9/dp2-graph.png)
*DP2: TaskGroup ingest (silver → gold_dim → gold_fact) → validate_gold. Ảnh chụp trước khi thêm 2 task
`drop_gold_fk` / `add_gold_constraints` (gỡ và gắn lại FK quanh bước ghi Gold, xem [openlineage.md](openlineage.md) mục 4).*

![DP3 graph](images/phase9/dp3-graph.png)
*DP3: feature_offline → validate_features (ảnh chụp trước khi thêm `publish_features`, xem [write_audit_publish.md](write_audit_publish.md)).*

![Connections](images/phase9/airflow-connections.png)
*Connection `postgres_gold` trong Airflow.*

![Variables](images/phase9/airflow-variables.png)
*Variables `spark_master`, `minio_endpoint` trong Airflow.*

---

## Ghi chú vận hành
- Standalone dùng **SQLite + SequentialExecutor** (chạy 1 task/lần) — phù hợp demo, không dùng
  production (Airflow tự cảnh báo banner). Nếu chạy nhiều DAG song song dễ nghẽn → trigger lần lượt.
- Metadata (DAG history) nằm trong SQLite **trong container**: `docker compose stop/start` giữ
  nguyên; `up --build`/recreate sẽ reset lịch sử run (connections/variables khai báo bằng env nên
  không mất). Ảnh danh sách DAG ở trên chụp trước lần recreate gần nhất.
- DAG đang để **paused** (không tự chạy hằng ngày); bật trong UI hoặc `airflow dags unpause <dag>`.
